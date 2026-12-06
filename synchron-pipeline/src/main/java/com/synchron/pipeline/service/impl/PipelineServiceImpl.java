package com.synchron.pipeline.service.impl;

import com.synchron.common.exception.BizException;
import com.synchron.common.result.Result;
import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
import com.synchron.pipeline.client.ScheduleClient;
import com.synchron.pipeline.config.DebeziumConfig;
import com.synchron.pipeline.engine.EngineRunner;
import com.synchron.pipeline.entity.PipelineRun;
import com.synchron.pipeline.mapper.PipelineRunMapper;
import com.synchron.pipeline.service.PipelineService;
import org.elasticsearch.action.admin.indices.get.GetIndexRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.support.PropertiesLoaderSupport;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.common.xcontent.XContentType;
import org.springframework.dao.DataAccessException;

import java.util.Properties;

/**
 * 管道服务的管理层：负责“该不该启动、启动前检查什么、启动完报告什么”，
 * 具体的启动/关闭动作交给 EngineRunner，具体的事件处理交给 ChangeConsumer。
 * 三个方法（start / stop / status）共用同一份内存状态（在 EngineRunner 里）。
 */
@Service
@Slf4j
public class PipelineServiceImpl implements PipelineService {

    /**
     * 回调调度服务拿 TaskDTO 用（因为任务定义存在调度层，不在这边）。
     */
    @Autowired
    private ScheduleClient scheduleClient;

    /**
     * 生成那 21 项 Debezium 参数。
     */
    @Autowired
    private DebeziumConfig debeziumConfig;

    /**
     * 引擎功能包：启动、关闭、状态。
     */
    @Autowired
    private EngineRunner engineRunner;

    /**
     * required = false 的意思：这个 Bean 不存在也不报错。
     * 为什么需要：scaffold / connectivity 两种配置档不连管理库，就没有这个 mapper。
     * 代价：用之前必须判 null（下面那些 if (pipelineRunMapper == null) 就是因为这个）。
     */
    @Autowired(required = false)
    private PipelineRunMapper pipelineRunMapper;

    /**
     * 同上：scaffold 模式不连 ES，就没有这个客户端。
     * 只有 local 模式才会真的注入进来。
     */
    @Autowired(required = false)
    private RestHighLevelClient esClient;

    /**
     * 把商品对象转成 ES 写入用的 JSON 字符串。
     * 为什么用它而不是手拼字符串：ProductVO 上有 @JsonProperty("updated_at")，
     * 手拼会漏掉下划线，写进 ES 的字段名就跟 mapping 对不上。
     */
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private PropertiesLoaderSupport propertiesLoaderSupport;

    /**
     * 启动唯一的采集引擎。
     * 顺序很重要：先查内存 → 再查表 → 再问调度 → 再拼参数 → 再查文件 → 再查索引 → 最后才真启动。
     * <p>
     * 这个方法自己不建引擎、不碰 binlog，它只做两件事：
     * ① 把"能不能启动"查清楚——任何一项不过就抛异常，引擎根本不会被建出来；
     * ② 查全过了，把参数和"这次是首次还是恢复"的结论交给 EngineRunner，由它去建。
     * <p>
     * 为什么每一步都要在这里查：EngineRunner.start() 一旦调用，接口就返回 INITIALIZING 了，
     * 之后引擎在后台线程里出错，用户只能看到一句"请检查本地日志"。
     * 能在这一步拦住的问题，不要留给后台。
     * <p>
     * 九步里每一步查的是不同的来源：内存（引擎状态）→ 表（initialized）→ 调度服务（任务定义）
     * → 配置类（21 项参数）→ 参数里的账号密码 → 磁盘（两个恢复文件）→ ES（索引在不在）。
     * 前面的查完了，后面的才有输入可用，所以顺序不能换。
     */
    @Override
    public PipelineVO start() {
        // 内存里已经有一台在跑，或者有一台正在初始化，再建就是第二台，直接返回现状
        if ("INITIALIZING".equals(engineRunner.state()) || "RUNNING".equals(engineRunner.state())) {
            // 返回的是当前状态快照，调用方看到"本来就在跑"，这不算错误
            return status();
        }

        // 读不到那一行、或者 initialized 是 null，requireRun 自己抛 503
        PipelineRun run = requireRun();

        // Feign 回来的不是 TaskDTO 本体，是 Result 包装
        Result<TaskDTO> definition = scheduleClient.definition();
        // 整个为 null / code 不是 1 / data 为 null，三样任一不过就拒
        if (definition == null || !Integer.valueOf(1).equals(definition.getCode()) || definition.getData() == null) {
            // 调度那边没给东西，是上游故障不是调用方参数错，所以 503
            throw new BizException(503, "无法获取任务定义");
        }
        // 剥掉包装，后面用的是里面那份任务定义
        TaskDTO taskDTO = definition.getData();

        // 21 项参数在这里拼，入参只要 TaskDTO，真正用到的只有库名、表名、时区
        Properties properties = debeziumConfig.createProperties(taskDTO);

        // 第二个参数 "" 是默认值：key 不存在时拿到空串，不会因为 null 调 isBlank 而 NPE
        // 账号密码缺任何一个都连不上，所以用 ||
        if (properties.getProperty("database.user", "").isBlank() ||
            properties.getProperty("database.password", "").isBlank()) {
            // 在这里拦，比让引擎在后台线程里报"请检查本地日志"清楚得多
            throw new BizException(503, "数据库账号密码不能为空");
        }

        // 表里记的"全量做完没"和磁盘上两个恢复文件对账，对不上抛 409
        checkRecoveryFiles(run, properties);
        // 索引不存在，引擎起来后每条写入都会失败，所以提前拦
        checkIndex(taskDTO.getTargetIndex());
        // 从 initialized 那一列算这次是"恢复"还是"首次"；包装类型用 equals 防拆箱 NPE
        boolean resuming = Boolean.TRUE.equals(run.getInitialized());
        // 查全过了才真建引擎，这一步之后出问题只能在后台日志里看
        engineRunner.start(properties, resuming);
        // 把最新状态回给调用方
        return status();
    }

    /**
     * 停止引擎。具体关闭和等待都在 EngineRunner 里做，这里只负责报告结果。
     */
    @Override
    public PipelineVO stop() {
        engineRunner.stop();
        return status();
    }

    /**
     * 报告真实状态。
     * 运行状态和错误怎么显示，交给 EngineRunner 决定；这里只负责把数据库里的两样东西传进去。
     * <p>
     * 为什么要传：EngineRunner 判断“该不该显示库里的旧错误”时，
     * 需要知道库里现在存的是什么，但它自己不查库，所以由这里查好递过去。
     */
    @Override
    public PipelineVO status() {
        PipelineRun run = null;

        // 只有连了管理库（local 模式）才能读
        if (pipelineRunMapper != null) {
            run = pipelineRunMapper.selectById(1L);
            if (run == null) {
                throw new BizException(503, "任务 1 的管道记录不存在");
            }
        }

        // 库里的旧错误，可能为 null
        String storedError = run == null ? null : run.getLastError();

        // 状态和错误的显示规则在 EngineRunner 里，这里把旧错误递进去让它自己决定用不用
        PipelineVO result = engineRunner.status(storedError);

        // 初始化标记只有库里有，补上去
        if (run != null) {
            result.setInitialized(run.getInitialized());
        }

        return result;
    }

    /**
     * 读 pipeline_run 里任务 1 那一行。
     * 读不到就明确报错，不要用默认值糊过去。
     */
    private PipelineRun requireRun() {
        if (pipelineRunMapper == null) {
            throw new BizException(503, "请使用 local 配置连接管理库");
        }
        PipelineRun run = pipelineRunMapper.selectById(1L);
        if (run == null || run.getInitialized() == null) {
            throw new BizException(503, "任务 1 的初始化记录不可用");
        }
        return run;
    }

    /**
     * 启动前先核对两件事：表里记的「做完了没」，和磁盘上两个进度文件在不在、能不能用。
     * 这两样必须对得上才放行，因为一旦启动，引擎就会从它自己认为的位置接着读，
     * 而那个位置可能不是你想要的位置 —— 中间那段变更会悄悄丢掉，还不报错。
     * <p>
     * 两个文件是干什么的：
     * offsets.dat            记「binlog 读到第几行」，重启后靠它接着读
     * schema-history.dat     记「这张表以前长什么样」，表结构改过要靠它还原
     * <p>
     * 四种组合，只有两种能过：
     * 1 + 文件都在且可用     → 放行（恢复启动）
     * 0 + 文件都不在         → 放行（首次全量）
     * 1 + 缺文件             → 409，不知道读到哪了，硬跑会丢数据
     * 0 + 文件还在           → 409，上次首轮半路中断，要求成套重置
     */
    private void checkRecoveryFiles(PipelineRun run, Properties properties) {
        // 表里记的"全量做完没"，来自 pipeline_run.initialized
        Boolean initialized = run.getInitialized();
        // 两个文件的路径都躺在 21 项参数里，key 名必须和 DebeziumConfig 写的完全一致
        Path offset = Path.of(properties.getProperty("offset.storage.file.filename"));
        Path history = Path.of(properties.getProperty("schema.history.internal.file.filename"));

        try {
            // 两个文件的规矩一模一样，放一个循环里各查一遍
            for (Path file : List.of(offset, history)) {
                BasicFileAttributes attributes;
                try {
                    // 只拿文件属性，不读内容，所以文件再大也不会慢
                    attributes = Files.readAttributes(file, BasicFileAttributes.class);
                } catch (NoSuchFileException e) {
                    // 只有"文件真的不在"才进这里，别的 IO 错误不会落到这个 catch
                    if (initialized) {
                        // 表说做完了、文件却没了：引擎不知道从哪接着读，硬跑就是悄悄丢数据
                        throw new BizException(409, "无法恢复同步：缺少 " + file.getFileName());
                    }
                    // 表说没做完、文件本来就不该有，属于正常，查下一个
                    continue;
                }
                // 走到这里文件一定存在，再按 initialized 分两支
                if (!initialized) {
                    // 表说没做完却有文件，两边打架，要求成套重置
                    throw new BizException(409, "首次全量未完成，但仍有 " + file.getFileName()
                        + "。请核对 ES 索引、恢复文件和初始化标记后，再成套重置");
                }
                // 文件存在，还要查它能不能真用：目录、空文件、没权限，任一不过都算不可用
                if (!attributes.isRegularFile() || attributes.size() == 0 || !Files.isReadable(file)) {
                    throw new BizException(409, "无法恢复同步：" + file.getFileName()
                        + " 为空、不可读或不是普通文件");
                }

            }
            // 循环外这一步只在一种情况下做
            if (!initialized) {
                // 首次全量引擎要自己往这两个目录里写文件，父目录不存在它建不了
                Files.createDirectories(offset.getParent());
                Files.createDirectories(history.getParent());
            }
        } catch (IOException | SecurityException e) {
            // 建目录失败或没权限，是本机环境问题，不是数据问题，所以 503
            throw new BizException(503, "无法检查恢复文件");
        }

    }

    /**
     * 确认目标索引已经建好。只做检查，绝不建索引、绝不改 mapping。
     * 为什么查：索引没建，引擎起来后每条写入都失败，报的还是写入错误，很难定位。
     */
    private void checkIndex(String index) {
        if (esClient == null) {
            throw new BizException(503, "请使用 local 配置连接 Elasticsearch");
        }
        try {
            // ES 7 的写法：问一下这个索引存不存在
            if (!esClient.indices().exists(new GetIndexRequest().indices(index), RequestOptions.DEFAULT)) {
                throw new BizException(409, "商品索引不存在，请先创建索引");
            }
        } catch (IOException e) {
            throw new BizException(503, "无法确认商品索引状态");
        }
    }


    /**
     * 管道已停止时，逐条执行调度发来的修复动作，只写 ES 并统计成败。
     * 这里不判断"该不该修"，那是调度的活；这里只负责"照单执行、如实报数"。
     *
     * @param items 修复动作列表，由调度组装后通过 P-04 传过来；
     *              List<RepairItemDTO>，每项含 documentId（商品 ID）、
     *              action（INDEX 覆盖写 / DELETE 删除）、product（当前完整商品，删除时为 null）
     * @return RepairVO，含 succeeded（实际成功条数）和 failed（失败条数），
     * 两个都是 Integer，不落任何表
     */
    @Override
    public RepairVO repair(List<RepairItemDTO> items) {

        // 空列表没有意义：不写任何东西，也不该假装成功
        if (items == null || items.isEmpty()) {
            throw new BizException(400, "至少提供一条修复动作");
        }

        // 锁外先取索引名。为什么不写死 "synchron-product"：
        // 索引名一直来自 TaskDTO，写死的话以后改索引名这里一定漏改。
        // 为什么不放锁里调：这是一次 Feign 调用，持锁期间做网络请求会把别的请求全堵住。
        Result<TaskDTO> response = scheduleClient.definition();
        if (response == null || !Integer.valueOf(1).equals(response.getCode())
            || response.getData() == null) {
            throw new BizException(503, "调度服务未返回任务定义");
        }
        // targetIndex：String，ES 索引名，例如 "synchron-product"
        String targetIndex = response.getData().getTargetIndex();

        // 先把整份请求校验完再写。
        // 为什么不在循环里边写边校验：如果第 3 条参数有问题，
        // 前 2 条已经写进 ES 了，这份请求就成了"写了一半"，调度那边没法记账。
        for (RepairItemDTO item : items) {
            validateRepairItem(item);
        }

        // 用 engineRunner 当锁，是因为 EngineRunner.start() 本身就是 synchronized 方法，
        // 锁的是这个对象。这样"检查已停止"和"真正写 ES"在同一个临界区里，
        // 中间不会插进来一个启动请求，避免两条路径同时写同一个商品文档。
        // 代价：EngineRunner.status() 也是 synchronized，修复期间 GET /status 会排队等。
        // 差异只有几条时这点等待无感；差异上千条时这里会成为瓶颈。
        synchronized (engineRunner) {

            // 进锁之后重新确认一次前提条件，不能在外面查完就信
            requireRepairReady(targetIndex);

            // 成功计数：Integer，本次实际写成功的条数
            int succeeded = 0;
            // 失败计数：Integer，本次没得到确认的条数，调度会把这些差异留着下次再修
            int failed = 0;

            for (RepairItemDTO item : items) {
                try {
                    // applyRepairItem 返回 true 表示 ES 明确确认了这次写入
                    if (applyRepairItem(item, targetIndex)) {
                        succeeded++;
                    } else {
                        failed++;
                    }
                } catch (IOException | ElasticsearchException e) {
                    // 单条出异常不影响后面的：记一条失败，接着处理下一条。
                    // 为什么不是整批回滚：ES 没有跨文档事务，已经写进去的撤不回来，
                    // 唯一诚实的做法是如实数出成功几条、失败几条。
                    failed++;
                    log.warn("修复商品失败，documentId={}，action={}",
                        item.getDocumentId(), item.getAction(), e);
                }
            }

            // 把两个计数装进返回对象。RepairVO 没有对应表，它只是一份"这次干了多少"的汇总
            RepairVO result = new RepairVO();
            result.setSucceeded(succeeded);
            result.setFailed(failed);
            return result;
        }
    }


    /**
     * 确认现在真的可以写 ES：引擎已停、首次全量做完、目标索引存在。
     * 这三条任一不满足，写进去的数据都会是错的，所以必须在写第一条之前拦住。
     *
     * @param targetIndex String，要写入的 ES 索引名，来自 TaskDTO
     */
    private void requireRepairReady(String targetIndex) {

        // 第一关：引擎必须真的停了。
        // 为什么：引擎在跑的时候，它的消费线程也在写同一批文档，
        // 两条路径同时写，最后谁的版本留下是不确定的。
        if (!"STOPPED".equals(engineRunner.state())) {
            throw new BizException(409, "请先停止采集再修复");
        }

        // run：pipeline_run 里任务 1 那一行，含 initialized（首次全量做完没）
        PipelineRun run;
        try {
            run = requireRun();
        } catch (DataAccessException e) {
            // 管理库连接出问题，属于依赖故障，不是业务状态问题
            throw new BizException(503, "无法读取管道初始化状态");
        }

        // 第二关：首次全量必须已完成。
        // 为什么：没做完的时候 ES 里只有一部分商品，这时候"修"等于在一片残缺的数据上做局部修补
        if (!Boolean.TRUE.equals(run.getInitialized())) {
            throw new BizException(409, "首次全量尚未完成，暂不能修复");
        }

        // 第三关：索引本身要存在，而且要能连上 ES。
        // checkIndex 内部已经处理了 esClient 为 null（非 local 配置）和输入输出异常，
        // 它抛的是 BizException，直接穿透出去就是想要的 409/503。
        // 外面这层 catch 捕的是 ES 客户端自己抛的 ElasticsearchException
        // （checkIndex 内部只捕了 IOException，这一类会穿出来）
        try {
            checkIndex(targetIndex);
        } catch (ElasticsearchException e) {
            throw new BizException(503, "无法确认修复目标索引的状态");
        }
    }


    /**
     * 校验一条修复动作是否可以用来写 ES。参数不合法直接 400，不做任何写入。
     *
     * @param item RepairItemDTO，一条修复动作；可能为 null（列表里塞了空元素）
     */
    private void validateRepairItem(RepairItemDTO item) {

        // documentId：String，商品主键。它同时会被当作 ES 的 _id 用，所以必须合法
        if (item == null || !isValidDocumentId(item.getDocumentId())) {
            throw new BizException(400, "修复动作缺少合法的商品 ID");
        }

        // action：String，"INDEX" 或 "DELETE"
        String action = item.getAction();

        // 删除不需要商品内容，ID 合法就够了
        if ("DELETE".equals(action)) {
            return;
        }

        // 既不是 DELETE 也不是 INDEX，说明上游传错了，不能猜
        if (!"INDEX".equals(action)) {
            throw new BizException(400, "修复动作只能是 INDEX 或 DELETE");
        }

        // product：ProductVO，覆盖写时的最新商品内容，删除时为 null
        ProductVO product = item.getProduct();

        // 为什么 id 必须对上：INDEX 是用 documentId 当 _id 去覆盖整份文档。
        // 如果 documentId 是 "2" 而 product.id 是 "3"，
        // 就会把商品 3 的内容写进商品 2 的文档里，ES 里那条记录的 _id 和 _source.id 从此互相矛盾。
        if (product == null || !item.getDocumentId().equals(product.getId())) {
            throw new BizException(400, "INDEX 必须提供商品，且商品 ID 要和 documentId 一致");
        }

        // INDEX 是整份覆盖，不是局部更新：漏一个字段，那个字段就从文档里消失，
        // 而且 ES 不会报错，数据是静默残缺的；残缺之后 check() 会永远判 VALUE_MISMATCH，两边都有，但字段值不同
        // 这条校验就是不让残缺数据有机会写进去。
        if (product.getName() == null
            || product.getPrice() == null || product.getPrice().isBlank()
            || product.getStatus() == null
            || product.getUpdatedAt() == null || product.getUpdatedAt().isBlank()) {
            throw new BizException(400, "INDEX 必须提供完整的商品内容");
        }
    }


    /**
     * 判断商品 ID 是不是一个合法的正整数字符串。
     *
     * @param documentId String，待检查的商品 ID，例如 "101"
     * @return boolean，合法返回 true
     */
    private boolean isValidDocumentId(String documentId) {

        if (documentId == null) {
            return false;
        }

        try {
            // 先按数字解析，解析不了说明根本不是数字
            long id = Long.parseLong(documentId);

            // 转回字符串再比一次，是为了顺手排除 "001"、" +1" 这种
            // 能解析成数字、但跟 ES 里真实 _id 写法不一致的形式
            return id > 0 && Long.toString(id).equals(documentId);
        } catch (NumberFormatException e) {
            return false;
        }
    }


    /**
     * 按 action 覆盖写或删除一条 ES 文档，返回 ES 是否明确确认。
     * 本方法只做四件事：选请求类型、拼请求、拿响应、按两个信号判成功。
     * 请求类和响应类全是 ES 官方客户端的，我们只负责"怎么拼、成功标准怎么定"。
     *
     * @param item        RepairItemDTO，一条修复动作
     * @param targetIndex String，要写入的索引名
     * @return boolean，true 表示 ES 明确确认了这次写入；false 表示没确认，调度应保留该差异
     * @throws IOException ES 客户端 IO 层出错时抛出，由调用方记失败
     */
    private boolean applyRepairItem(RepairItemDTO item, String targetIndex) throws IOException {

        // documentId：String，这条差异对应的 ES 文档 _id。
        //   来源 item.getDocumentId()。validateRepairItem() 已确认它和 product.id 逐字符相同，
        //   所以这里直接拿来当 _id 用，不用再校验
        String documentId = item.getDocumentId();

        // response：ES 的写入/删除响应。
        //   类型 DocWriteResponse —— ES 官方类，是 IndexResponse 和 DeleteResponse 的共同父类。
        //   两个分支返回不同子类，靠父类这一个变量接住，后面才能统一调 getResult() / getShardInfo()
        //   只声明不赋值，编译器允许，因为下面 if / else 两个分支一定会给它赋值
        DocWriteResponse response;

        // expectedResult：boolean，这次动作算不算"成功"。
        //   注意它和"ES 答没答复"是两件事 —— 它判的是"答复的内容符不符合预期"
        boolean expectedResult;

        // item.getAction()：String，只有 INDEX（写）和 DELETE（删）两个合法值，
        //   合法性在 validateRepairItem() 里已经挡过一遍。
        //   常量写在前面（"INDEX".equals(...)）是老写法，好处是 getAction() 返回 null 时不空指针
        if ("INDEX".equals(item.getAction())) {

            // IndexRequest：ES 官方类。new IndexRequest(索引名) = "我要往这个索引写一份文档"。
            //   构造器只收索引名，其余参数靠链式方法一个个补
            IndexRequest request = new IndexRequest(targetIndex)
                // .id(...)：官方 builder 方法，指定这份文档的 _id（类型 String）。
                //   为什么用商品 ID 当 _id：ES 靠 _id 唯一识别文档。
                //   同一个商品每次用同一个 _id，写进去就是覆盖，天然幂等；
                //   用随机 _id 的话，同一个商品会散成好几份文档，永远对不上 MySQL
                .id(documentId)
                // .source(...)：官方 builder 方法，设文档正文。
                //   第一个参数：正文本身，一串 JSON 文本
                //   第二个参数 XContentType.JSON：告诉 ES "这串是 JSON"，不传会被当成未知格式
                .source(objectMapper.writeValueAsString(item.getProduct()), XContentType.JSON);

            // ── 上面 .source 里那两个调用单独说 ──
            // item.getProduct()：ProductVO，五个字段 id/name/price/status/updated_at。
            //   来源是调度那边重查 MySQL 拿到的实时内容，不是从 sync_diff.detail 里抠出来的
            // objectMapper：Jackson 的 ObjectMapper，Spring Boot 内置，在类里注入
            // writeValueAsString(...)：Jackson 方法，Java 对象 → JSON 字符串。
            //   它抛 JsonProcessingException，而它继承 IOException，
            //   所以方法签名上写一个 IOException 就把它一起覆盖了

            // esClient：RestHighLevelClient，ES 官方客户端，在类里注入。
            // index(请求, 选项)：官方方法，真正发 HTTP 到 ES。
            //   第二个参数 RequestOptions.DEFAULT：官方提供的默认单例，用默认超时和默认重试
            //   同步调用 —— 方法返回时 ES 已经答复了，不是"发出去就不管"
            response = esClient.index(request, RequestOptions.DEFAULT);

            // response.getResult()：IndexResponse 的官方方法，
            //   返回 DocWriteResponse.Result 枚举，就是这个文档主分片处理完的结论。
            //   CREATED = 这个 _id 以前不存在，新建了；UPDATED = 以前存在，整份被覆盖了。
            //   用 index 写，ES 只会回这两个值，两种都算成功 —— 修复要的是"ES 里现在是这份内容"，
            //   是新建还是覆盖不重要
            expectedResult = response.getResult() == DocWriteResponse.Result.CREATED
                || response.getResult() == DocWriteResponse.Result.UPDATED;
        } else {
            // 走到这里 action 一定是 DELETE —— validateRepairItem() 已经把其他值挡掉了

            // DeleteRequest：ES 官方类。构造器直接收两个参数：索引名 + 要删的 _id。
            //   跟 IndexRequest 不同，删不需要 .source()，因为不用提供内容
            DeleteRequest request = new DeleteRequest(targetIndex, documentId);

            // delete(请求, 选项)：官方方法，同样同步调用，返回 DeleteResponse
            response = esClient.delete(request, RequestOptions.DEFAULT);

            // NOT_FOUND 特意算成功：修复删除的目标是"ES 里不该有这条"，
            //   本来就没有说明目标已经达成。
            //   算成失败会让你反复去修一条永远修不好的差异，把 repaired 永远卡在 0
            expectedResult = response.getResult() == DocWriteResponse.Result.DELETED
                || response.getResult() == DocWriteResponse.Result.NOT_FOUND;
        }

        // 结果对不对是一个信号，分片有没有全成功是另一个信号。
        // 主分片写成功时 result 可能仍是 CREATED，但副本分片失败了，这条数据在副本上是缺的，等于写残了。
        // 合成一个 if 一起判，日志一次打全，四个值对着看就知道是哪一层出的事
        if (!expectedResult || response.getShardInfo().getFailed() > 0) {
            // getShardInfo()：DocWriteResponse 的官方方法，返回 ShardInfo（这条写入的分片统计）
            // getFailed()：ShardInfo 的官方方法，失败的分片数，类型 int
            log.warn("ES 未完整确认修复，documentId={}，action={}，result={}，失败分片数={}",
                documentId, item.getAction(), response.getResult(), response.getShardInfo().getFailed());
            return false;
        }

        // 两关都过，才算 ES 完整确认了这次动作
        return true;
    }


}
