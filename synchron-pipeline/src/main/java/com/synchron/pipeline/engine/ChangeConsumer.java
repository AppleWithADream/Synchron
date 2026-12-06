package com.synchron.pipeline.engine;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.synchron.common.exception.BizException;
import com.synchron.model.vo.PipelineVO;
import com.synchron.model.vo.ProductVO;
import com.synchron.pipeline.entity.PipelineRun;
import com.synchron.pipeline.mapper.PipelineRunMapper;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.common.xcontent.XContentType;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 变更消费者 —— 引擎的“收货窗口”。
 *
 * 引擎从 MySQL 读完数据后，不知道往哪儿放，于是每攒够一批事件，
 * 就调用这个类的 handleBatch，把整批交给我们。
 *
 * 这个类负责四件事：
 *   1. 把每条事件转成商品对象（交给 DocConverter）
 *   2. 把商品对象写进 ES
 *   3. 首次全量的最后一条写成功后，把 pipeline_run 的 initialized 从 0 改成 1
 *   4. 全部写成功后，告诉引擎“这批处理完了”，让位点往前推
 *
 * 关键原则：只要有一条写失败，整批都不签收，引擎下次从原位点重放整批。
 */
@Component
public class ChangeConsumer implements DebeziumEngine.ChangeConsumer<RecordChangeEvent<SourceRecord>> {

    /**
     * ES 索引名。本项目只有一个商品任务，只对应这一个索引，写死成常量，不从配置读。
     */
    private static final String PRODUCT_INDEX = "synchron-product";

    /**
     * 本任务在 pipeline_run 表里的固定主键。
     * pipeline_run 只有一行数据，id 是 1，没有自增，所以这里写死。
     */
    private static final Long PIPELINE_RUN_ID = 1L;

    /** 事件转换器。一条原始事件 -> 一个干净的 ProductVO（只有 5 个商品字段）。 */
    @Autowired
    private DocConverter docConverter;

    /**
     * ObjectMapper 是 Jackson 库里的类，不是我们写的。
     * 它唯一的作用是把 Java 对象和 JSON 字符串互相转。
     * 这里需要它，是因为 ES 只认 JSON 字符串，不认 Java 对象。
     */
    @Autowired
    private ObjectMapper objectMapper;

    /**
     * RestHighLevelClient 是 ES 官方客户端里的类，不是我们写的。
     * 它负责跟 ES 服务器通信：写文档、删文档，全靠它发 HTTP 请求。
     *
     * required = false 的含义：能找到就注入，找不到就注入 null，不报错。
     * 为什么允许找不到：EsConfig 上写了 @Profile({"local", "connectivity"})，
     * 只有这两个环境才会创建这个客户端，别的环境没有。
     * 所以这里允许是 null，然后在方法里判 null 给出清楚提示，而不是启动时一脸懵地失败。
     */
    @Autowired(required = false)
    private RestHighLevelClient esClient;

    /**
     * 操作 pipeline_run 表的 Mapper，MyBatis-Plus 的 BaseMapper 实现。
     * 用它把 initialized 从 0 改成 1。
     *
     * 同样写 required = false：非 local 环境可能没扫描这个 Mapper，
     * 那就注入 null，等到真要改的时候再报 503，而不是启动就失败。
     */
    @Autowired(required = false)
    private PipelineRunMapper pipelineRunMapper;

    /**
     * EngineRunner 交过来的“快照完成通知”。
     * ChangeConsumer 自己不注入 EngineRunner（那样会形成循环依赖），
     * 而是由 EngineRunner 在启动完成后，把自己的 markRunning 方法作为 Runnable 放进这里。
     *
     * 用 volatile 修饰：这个字段会在 EngineRunner 的线程里被写，在引擎线程里被读，
     * volatile 保证一个线程改了，另一个线程立刻能看到。
     */
    private volatile Runnable snapshotCompletedCallback;

    /**
     * 接收 EngineRunner 提供的快照完成回调。
     * 由 EngineRunner 在 @PostConstruct 里调用一次，之后不再变。
     */
    public void setSnapshotCompletedCallback(Runnable callback) {
        this.snapshotCompletedCallback = callback;
    }

    /**
     * 一对展示用位点：文件名和位置绑在一起，不能拆开用。
     * 用 record 是因为它只是“两个值打包”，内容不会改。
     */
    private record BinlogPosition(String file, long pos) {}

    /**
     * 最近一次成功处理的增量记录在 binlog 里的位置。
     *
     * volatile：写它的是引擎消费线程，读它的是 HTTP 查询线程（status 接口）；
     * 不加的话查询线程可能一直看到旧值，页面位点永远不更新。
     *
     * 一开始是 null：进程刚起来一条都没消费过，本就不知道该显示什么。
     * 这时接口返回 binlogFile / binlogPos 都是 null，表示“无法确定”，不是 bug。
     */
    private volatile BinlogPosition lastProcessedPosition;

    /**
     * 从这一批已经处理完的事件里，倒着找最后一条带位点的增量记录，记下来。
     *
     * 参数 records 是谁给的：Debezium 引擎给的，不是我们自己造的。
     * 只由本类的 handleBatch 在整批成功后调用，每批一次。
     * 类型拆开看：
     *   List              -> 一批，不是一条
     *   RecordChangeEvent -> Debezium 的事件外壳
     *   SourceRecord      -> Kafka Connect 的数据结构，真正的行数据在它的 value() 里
     */
    private void updateDisplayPosition(List<RecordChangeEvent<SourceRecord>> records) {

        // 接口没保证一定不是 null，判一下再遍历
        if (records == null) {
            return;
        }

        // 倒着遍历：位点要的是“这一批推进到哪了”，也就是最后一条命中的，所以从尾巴开始
        for (int i = records.size() - 1; i >= 0; i--) {

            // 剥掉 Debezium 的外壳，拿到里面那条 Kafka Connect 记录
            SourceRecord record = records.get(i).record();

            // record.value() 是这条记录的数据本体，类型是 Object：
            //   正常行 -> Struct（Kafka Connect 里“带 schema 的 Map”，能按字段名取值）
            //   墓碑   -> null（删除后 Debezium 会补发一条空值记录，表示这行没了）
            //
            // op 是 Struct 里的“操作类型”字段，四种取值：
            //   r = read（全量快照读出来的）、c = create（插入）
            //   u = update（更新）、d = delete（删除）
            // 快照记录（r）不是从 binlog 读的，不带位点，所以跳过
            if (!(record.value() instanceof Struct value)
                || "r".equals(value.getString("op"))) {
                continue;
            }

            // source 是 Struct 里的一个嵌套 Struct，内容是“这条记录从哪个 binlog 位置读来的”，
            // 由 Debezium 的 MySQL 连接器填，不是我们造的。里面有两个字段我们要用：
            //   file -> binlog 文件名，String
            //   pos  -> 这条记录在文件里的字节偏移，Long
            // 逐层判是因为任何一层缺了都取不到值
            if (value.schema().field("source") == null
                || !(value.get("source") instanceof Struct source)
                || source.schema().field("file") == null
                || source.schema().field("pos") == null) {
                continue;
            }

            // get 返回的是 Object，编译期不知道具体类型，先接成 Object 再判
            Object fileValue = source.get("file");
            Object posValue = source.get("pos");

            // 文件名必须是字符串且不是空白串；位置必须是数字且不小于 0
            // 两个都满足才认这是一条可用位点
            // 注意这里写的是类的字段 lastProcessedPosition，不是局部变量：
            // status 接口在另一个线程读它，所以必须存到字段上
            if (fileValue instanceof String file && !file.isBlank()
                && posValue instanceof Number pos && pos.longValue() >= 0) {
                lastProcessedPosition = new BinlogPosition(file, pos.longValue());
                return;   // 最后一条找到了就够了，不用再往前翻
            }
        }
    }


    /**
     * 把记下来的位点填进状态响应，让外部查询接口能看到。
     *
     * 没有 public：只有同包的 EngineRunner 在 status() 里调，外部不需要知道。
     *
     * 参数 result 是谁给的：EngineRunner.status() 里 new 出来的 PipelineVO，
     * 填完由那个方法原样返回给 HTTP 调用方。这里只往里塞值，不负责创建。
     */
    void fillDisplayPosition(PipelineVO result) {
        // lastProcessedPosition 是本类的 volatile 字段，类型 BinlogPosition：
        //   file -> binlog 文件名，String
        //   pos  -> 这条记录在文件里的字节偏移，long
        //   初值 null 表示进程起来后还没消费过任何增量，位点无法确定
        //
        // 先抄进局部变量 position，而不是下面直接判字段：
        //   直接判字段的话，判空读一次、setBinlogFile 再读一次、setBinlogPos 又读一次，
        //   这三次之间可能被消费线程改掉；抄一次后面只认这一个对象，
        //   不会出现“判的时候非空、取的时候变 null”的空指针
        BinlogPosition position = lastProcessedPosition;

        // position 为 null 时什么都不填：result 是每次请求 new 出来的新对象，
        // binlogFile / binlogPos 本来就是 null，不填就等于保持“无法确定”
        if (position != null) {

            // file() 是 record 的自动访问器（不是 getFile），返回构造时传进来的文件名
            // 写进 PipelineVO.binlogFile（String），最终出现在 status 接口返回的 JSON 里
            result.setBinlogFile(position.file());

            // pos() 同上，返回 long，自动装箱成 PipelineVO.binlogPos 的 Long
            result.setBinlogPos(position.pos());
        }
    }

    /**
     * 引擎每攒一批事件就调这个方法，把整批交给我们。
     *
     * 参数 records：这一批事件。可能是 1 条，也可能 5 条、50 条，数量由引擎决定。
     * 参数 committer：签收器。处理完了用它告诉引擎“这批可以往前推了”。
     */
    @Override
    public void handleBatch(List<RecordChangeEvent<SourceRecord>> records,
                            DebeziumEngine.RecordCommitter<RecordChangeEvent<SourceRecord>> committer) throws InterruptedException {

        // 客户端没造出来（比如不是 local 环境），直接报错，别往下走
        if (esClient == null) {
            throw new BizException(503, "请使用 local 配置连接 Elasticsearch");
        }

        // 这一批里有没有“快照最后一条”。
        // 默认 false，只有在真的写成功了最后一条之后才会变成 true。
        boolean snapshotCompleted = false;

        // ===== 第一层：当场重试 ES 写入 =====
        // ES 临时断网时，不要一条失败就整批放弃，当场多试几次。
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                snapshotCompleted = false;   // 每轮重试先清零：防止上一轮置的 true 残留到这一轮

                if (records != null) {
                    for (RecordChangeEvent<SourceRecord> event : records) {
                        writeEvent(event);                    // 先写：写成功了才可能置完成标记
                        if (isLastSnapshotRecord(event)) {    // 再判：这条是不是快照最后一条
                            snapshotCompleted = true;         // 是就记下来，等整批跑完再改库
                        }
                    }
                }

                // 整批写完了，跳出重试循环
                break;

            } catch (IOException e) {
                if (attempt < 3) {                     // 还有重试机会
                    Thread.sleep(1000);                // 歇 1 秒再试，给 ES 恢复时间
                } else {                               // 第 3 次也失败，放弃
                    throw new BizException(503, "Elasticsearch 服务异常");   // 报 503，位点不推
                }

            }
        }

        // ===== 快照收尾 =====
        // snapshotCompleted 为 true，说明快照最后一条已经成功写进 ES。
        if (snapshotCompleted) {      // 这一批里写过快照最后一条，才需要改库
            markInitialized();        // 把 pipeline_run.initialized 从 0 改成 1
        }

        // ===== 第二层：签收 =====
        if (records != null) {                              // 引擎可能给空批，先判一下
            for (RecordChangeEvent<SourceRecord> event : records) {
                committer.markProcessed(event);             // 每条一次：告诉引擎这条处理完了
            }
        }
        committer.markBatchFinished();                      // 整批一次：告诉引擎这批到此为止，位点可以推
        updateDisplayPosition(records);                     // 刷新内存里的显示位点，给状态接口查
    }

    /**
     * 处理单独一条事件：按操作类型决定是写、是删、还是跳过，然后调用对应动作。
     *
     * 入参 RecordChangeEvent<SourceRecord>：
     *   RecordChangeEvent 是 Debezium 引擎的"事件外壳"接口，<SourceRecord> 是它里面装的类型。
     *   为什么是 SourceRecord：Debezium 内核用的是 Kafka Connect 那套数据结构，
     *   一条 binlog / 快照行进来，会被包成一个 SourceRecord 对象。
     *
     * throws IOException：
     *   esClient.index(...) 和 esClient.delete(...) 的签名上都写着 throws IOException，
     *   这里不自己 try-catch，直接把异常往上抛给 handleBatch 统一重试 3 次。
     */
    private void writeEvent(RecordChangeEvent<SourceRecord> event) throws IOException {

        // 防御一：连事件对象本身都没有。正常流程不会出现，出现说明上层传参错了。
        if (event == null || event.record() == null) {
            throw new BizException(400, "采集事件为空");
        }

        // event 是外壳，event.record() 才是里面那条真正的记录。
        // Debezium 的 notifying(changeConsumer) 传进来的是外壳，
        // 所有字段（op、after、key、source）都在 record() 返回的这个对象里。
        SourceRecord record = event.record();

        // 防御二：墓碑事件（tombstone）。
        // Kafka Connect 的约定：一条记录被删除时，除了发"删除事件"本身，
        // 还会再补一条"value 为 null"的空记录，专门给日志压缩（log compaction）用，
        // 表示"这个 key 以后不会再有了，可以清掉历史"。
        // 它不是你的一行商品数据，没有任何 after 内容，所以跳过，既不处理也不报错。
        // ── 第 ① 段：墓碑 ────────────────────────────────────────────────
        if (record.value() == null){
            return;
        }

        // 第 1 步：确认 value 的类型，并且顺手取出来。
        // record.value() 的返回类型是 Object，没有任何类型保证——
        // 它可能是 Struct（正常事件）、可能是 null（墓碑，上面已经挡掉了）、也可能是别的。
        // 不确认就强转，转到一半类型不对会抛 ClassCastException，报错信息看不懂。
        //
        // 这里用的是 Java 16 的模式匹配写法：instanceof 判断通过的同时，
        // 直接把对象赋给名叫 value 的变量，省掉后面单独一行的强转。
        // 判断不通过就 throw，后面根本走不到，所以 value 一定是有值才被用到。
        //
        // Struct 是 Kafka Connect 定义的数据结构，可以理解成"带字段名和类型的 Map"，
        // 取字段用 getString / getStruct / get，都要写字段名。
        if (!(record.value() instanceof Struct value)) {
            throw new BizException(400, "商品事件不是预期的结构");
        }

        // 从事件里取操作类型。
        // op 的取值只有四种，是 Debezium 约定的：
        //   r = read，快照阶段读出来的行（也就是首次全量）
        //   c = create，新增
        //   u = update，修改
        //   d = delete，删除
        String op = value.getString("op");

        // ── 第 ② 段：删除分支 ──────────────────────────────────────────────
        if ("d".equals(op)){
            String id = productIdFromKey(record.key());
            deleteProduct(id);
            return;
        }

        // 分支二：快照读 / 新增 / 修改。
        // 这三种在 ES 里是同一个动作——把"这一行现在长什么样"覆盖写进去。
        // 不需要区分，因为文档 id 用的是商品 id，写第二次就是覆盖，天然幂等。
        if ("r".equals(op) || "c".equals(op) || "u".equals(op)) {

            // 用 DocConverter 把 Struct 转成 ProductVO。
            // 里面做的事：取 after 里的 5 个字段、金额转字符串、时间按上海时区带 +08:00。
            // 如果 op 是 r / c / u 但没有 after，DocConverter 会抛 400。
            ProductVO product = docConverter.convert(record);

            // ── 第 ③ 段：转换结果为空 ──────────────────────────────────────
            if (product == null){
                throw new BizException(400, "商品事件转换结果为空");
            }

            // positiveId 做两件事：
            //   ① 校验 id 是正整数（不能是 0、负数、非数字）
            //   ② 统一成 Long.toString 的形式，防止 "01" 和 "1" 在 ES 里变成两条不同文档
            String id = positiveId(product.getId());

            // ── 第 ④ 段：造写入请求 ────────────────────────────────────────
            IndexRequest request=new IndexRequest(PRODUCT_INDEX)
                .id(id)
                .source(objectMapper.writeValueAsString(product), XContentType.JSON);

            // ── 第 ⑤ 段：发出去，再确认它真写进去了 ──────────────────────────
            IndexResponse response=esClient.index(request, RequestOptions.DEFAULT);
            if (response.getResult() != DocWriteResponse.Result.CREATED && response.getResult() != DocWriteResponse.Result.UPDATED) {
                throw new BizException(503, "写入商品数据失败");
            }
            return;
        }

        // 分支三：op 不是 r / c / u / d 四个之一。
        // Debezium 理论上只发这四种，出现别的值说明事件来源不对，
        // 或者以后 Debezium 版本加了新类型但我们还没处理，直接报出来比静默跳过安全。
        throw new BizException(400, "未知的商品事件操作类型");
    }

    /**
     * 判断这条事件是不是当前表初始快照的最后一条。
     *
     *  要同时确认三件事：这条事件是不是快照读出来的、snapshot 这个信息藏在哪一层、
     *  它的哪种取值才算“最后一条”。
     *
     * 判断依据有三个，必须同时满足：
     *   1. op 是 r —— 只有快照记录才可能是“快照结束”，增量记录不会是
     *      （注意：Debezium 在某些场景下会在增量阶段也带出 snapshot 字段，只认 op=r 更保险）
     *   2. value 里能取到 source 结构 —— snapshot 这个信息藏在 source 里面，不在最外层
     *   3. source 里的 snapshot 值等于 "last" 或 "last_in_data_collection"
     *
     * 关于 snapshot 字段的三种值：
     *   true  —— 这条是快照阶段读到的，全量还在进行
     *   "last" —— 这条是快照的最后一条，全量刚要结束
     *   "last_in_data_collection" —— Debezium 新版里同样是“快照最后一条”的意思
     *   false —— 这条已经在读 binlog 增量，全量已结束
     *
     * 为什么用 toString() 再比较，而不是直接比较对象：
     *   snapshot 可能是 Boolean（true/false），也可能是 String（"last"）。
     *   先把它们都转成字符串，再统一按字符串比较，避免类型判断写一堆分支。
     *   Boolean.TRUE.toString() 得到 "true"，Boolean.FALSE.toString() 得到 "false"，
     *   String 的 "last" 得到 "last"，这样只比字符串就够了。
     *
     * 注意 snapshot 取出来的类型不固定：可能是 Boolean 的 true / false，
     * 也可能是 String 的 “last”。怎么比才不会出错，想清楚再动手。
     */
    private boolean isLastSnapshotRecord(RecordChangeEvent<SourceRecord> event) {
        if (!(event.record().value() instanceof Struct value)){   // value 是 Object，不是 Struct（含 null 墓碑）就没什么可读
            return false;
        }

        if (!"r".equals(value.getString("op"))) {                  // 只有 r（快照读）才可能是最后一条，c/u/d 直接排除
            return false;
        }

        String snapshot = value.getStruct("source").get("snapshot").toString();   // 先取 source 结构体，再拿 snapshot（类型不定，get 拿 Object），统一转字符串
        if (!"last".equals(snapshot) && !"last_in_data_collection".equals(snapshot)) {   // 两种快照模式的“最后一条”标记，都不是就不是
            return false;
        }
        return true;

    }

    /**
     * 把 pipeline_run 表里的 initialized 从 0 改成 1，然后通知引擎把状态改成 RUNNING。
     * 只有“快照最后一条已经写进 ES”之后才会走到这里。
     */
    private void markInitialized() {
        // Mapper 没注入（非 local 环境），改不了，报 503
        if (pipelineRunMapper == null) {
            throw new BizException(503, "无法更新初始化状态：管理库未连接");
        }

        PipelineRun pipelineRun = pipelineRunMapper.selectById(PIPELINE_RUN_ID);   // 先读这一行，拿当前是不是 1
        if (pipelineRun == null) {                                                 // 读不到：表里这行已经没了
            throw new BizException(503, "无法更新初始化状态：找不到对应运行");          // 服务端存储出了问题，报 503
        }

        if (!Boolean.TRUE.equals(pipelineRun.getInitialized())) {                     // 当前是 0 才要改，null 也按 0 处理
            int updated = pipelineRunMapper.update(Wrappers.<PipelineRun>lambdaUpdate()   // 条件更新，只动 initialized 这一列
                .eq(PipelineRun::getId, PIPELINE_RUN_ID)                                  // WHERE id = 1
                .set(PipelineRun::getInitialized, true));                                 // SET initialized = true
            if (updated != 1) {                                                           // 前面已确认这行在，0 行说明被删了
                throw new BizException(503, "无法更新初始化状态：更新错误");                 // 没改成功就不能装作成功
            }
        }

        if (snapshotCompletedCallback != null) {        // 没接上说明这个环境没有状态机，跳过就行，不能报错
            snapshotCompletedCallback.run();            // 通知 EngineRunner 把状态推到 RUNNING
        }

    }

    /**
     * 从删除事件的主键内容里取商品 ID。
     * 删除事件的 after 是空的，唯一可靠的信息就是 key 里的主键。
     */
    private String productIdFromKey(Object key) {
        if (!(key instanceof Struct keyStruct)) {
            throw new BizException(400, "删除事件缺少商品主键");
        }

        Object id = keyStruct.get("id");
        return positiveId(id == null ? null : id.toString());
    }

    /**
     * 校验商品 ID 必须是正整数，并统一成十进制字符串。
     * 为什么要校验：id 是写进 ES 的文档 id，脏 id 会污染索引。
     */
    private String positiveId(String id) {
        try {
            long number = Long.parseLong(id);
            if (number > 0) {
                return Long.toString(number);
            }
        } catch (NumberFormatException ignored) {
            // 转换失败时由下面统一报告主键错误。
        }

        throw new BizException(400, "商品主键必须是正整数");
    }

    /**
     * 按固定文档 id 删除 ES 里的商品。
     * 接受 NOT_FOUND：删除的目标是“ES 里没有这条”，本来就没有也算达成目标。
     */
    private void deleteProduct(String id) throws IOException {
        // ── 第 ① 段：把删除请求发出去 ──────────────────────────────────────
        DeleteResponse response=esClient.delete(
            new DeleteRequest(PRODUCT_INDEX, id),
            RequestOptions.DEFAULT
        );

        // ── 第 ② 段：这次删除算不算成功 ────────────────────────────────────
        if (response.getResult() != DocWriteResponse.Result.DELETED && response.getResult() != DocWriteResponse.Result.NOT_FOUND) {
            throw new BizException(503, "删除商品失败");
        }
    }

}
