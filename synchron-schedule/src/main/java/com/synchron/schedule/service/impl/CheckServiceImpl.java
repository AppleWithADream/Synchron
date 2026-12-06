package com.synchron.schedule.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.synchron.common.exception.BizException;
import com.synchron.common.result.Result;
import com.synchron.model.dto.RepairItemDTO;
import com.synchron.model.vo.PipelineVO;
import com.synchron.model.vo.ProductVO;
import com.synchron.model.vo.RepairVO;
import com.synchron.schedule.client.PipelineClient;
import com.synchron.schedule.config.TaskProperties;
import com.synchron.schedule.entity.SyncDiff;
import com.synchron.schedule.mapper.SyncDiffMapper;
import com.synchron.schedule.service.CheckService;
import feign.FeignException;
import lombok.extern.slf4j.Slf4j;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallbackWithoutResult;
import org.springframework.transaction.support.TransactionTemplate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.Map;

import java.io.IOException;
import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * 比较 MySQL 与 ES，并保存差异。
 * 必须比较两边的数据，才能发现 ES 多余的商品；修复时重读源库，避免使用旧快照。
 */

@Slf4j
@Service
public class CheckServiceImpl implements CheckService {

    /** 固定任务编号，这个项目只有一个任务。 */
    private static final long TASK_ID = 1L;

    /** 单边最多比较的商品条数。超过就不比了，避免把整库读进内存。 */
    private static final int MAX_PRODUCTS = 1000;

    /** 读源库商品的固定 SQL。表名固定，所以写死，不走 TaskProperties。 */
    private static final String SELECT_PRODUCT =
        "SELECT id, name, price, status, updated_at FROM t_product";

    /** 管道服务的 Feign 客户端，用来问它"现在能不能让我检查"。 */
    @Autowired
    private PipelineClient pipelineClient;

    /** 商品源库的 JDBC 工具，由 local 配置创建；非 local 下没有这个 Bean。 */
    @Autowired(required = false)
    @Qualifier("sourceJdbcTemplate")
    private JdbcTemplate sourceJdbcTemplate;

    /** ES 客户端，由 local 配置创建；check() 要读 ES 那边的商品。 */
    @Autowired(required = false)
    private RestHighLevelClient esClient;

    /** 差异表的 Mapper，check() 算完差异要写进 sync_diff。 */
    @Autowired(required = false)
    private SyncDiffMapper syncDiffMapper;

    /** 事务管理器，由 Spring Boot 按管理库的 DataSource 自动配置。5 号替换差异清单要用。 */
    @Autowired
    private PlatformTransactionManager transactionManager;

    /** 任务配置。取 targetIndex（写哪个 ES 索引）和 sourceTimeZone（源库时间按哪个时区理解）。 */
    @Autowired
    private TaskProperties taskProperties;

    /** 把 ES 命中的 JSON 文本还原成 ProductVO。由 Spring Boot 自动配置提供。 */
    @Autowired
    private ObjectMapper objectMapper;

    /**
     * S-04：检查前确认采集已停止、首次全量已做完。
     *
     * 现在只做到"确认能检查"，真正的双向比较在 2~5 号。
     *
     * @return 本次差异列表。1 号阶段先返回空列表，让这个方法能独立编译和验证
     * @throws BizException 409 = 采集还在跑或全量没做完；503 = 管道或本地依赖不可用
     */
    @Override
    public List<SyncDiff> check() {

        // 第一道门：采集必须真的停了，首次全量必须真的做完了。
        // 不满足就抛 409，后面一条 SQL 都不查
        requireReadyForMaintenance();

        // 第二道门：check() 自己独有的两个依赖。
        if (esClient == null) {
            throw new BizException(503, "请使用 local 配置连接 ES");
        }

        // 2 号：双边读取。MySQL 和 ES 各读最多 1001 条，超限各自抛 400
        // 结果暂时不参与比较（3~5 号才用），先保证两边都能完整读出来
        List<ProductRow> mysqlProducts = readMysqlProducts();
        List<ProductRow> esProducts = readEsProducts();

        // 3 号：两侧各自建 Map。键是 documentId（MySQL 用 product.id、ES 用 _id），
        //   值是五个字段归一化之后的 CompareProduct
        Map<String, CompareProduct> mysqlMap = buildProductMap(mysqlProducts);
        Map<String, CompareProduct> esMap = buildProductMap(esProducts);


        // 4 号：两遍遍历，算出三类差异
        List<SyncDiff> differences = findDifferences(mysqlMap, esMap);

        // 三个数字都要记：读了多少、比了多少、差了多少条。
        //   只打前两个看不出差异算得对不对
        log.info("check 完成：MySQL {} 条，ES {} 条，差异 {} 条",
            mysqlProducts.size(), esProducts.size(), differences.size());

        // 5 号：把本次差异整体写进 sync_diff（短事务：先删旧的，再插新的）
        replaceDifferences(differences);

        // 返回的列表已经被 insert 回填了数据库生成的自增 id
        return differences;

    }

    /**
     * S-04 和 S-05 共用：允许检查和修复之前，先把所有前提验一遍。
     *
     * 五层，从"数据可不可信"到"业务状态对不对"再到"依赖在不在"：
     *   1. 管道答复本身可不可信（Result 的 code 和 data）
     *   2. 状态字段有没有值（status / initialized 都不能是 null）
     *   3. 采集真的停了（否则 ES 一直在变，比出来的差异下一秒作废）
     *   4. 首次全量真的做完了（否则 ES 是半成品，差异绝大多数是假的）
     *   5. 调度这边的 sourceJdbcTemplate 和 syncDiffMapper 都在
     *
     * 为什么做成一个共用方法：check() 和 repair() 的这五条前提完全一样。
     *   各写一遍的后果是——将来给其中一个加新前提时，很可能漏掉另一个，
     *   两个入口的前提就悄悄不一致了。一处写，两个都用，改一次两个都变。
     */
    private void requireReadyForMaintenance() {
        // response：管道服务答复，类型 Result<PipelineVO>。
        //   只声明不赋值，因为 try 里可能抛异常提前走掉
        Result<PipelineVO> response;
        try {
            // pipelineClient：Feign 客户端，走 Nacos 服务名找 synchron-pipeline。
            // status()：对应管道的 GET /internal/v1/pipeline/status，返回 Result<PipelineVO>
            response = pipelineClient.status();
        } catch (FeignException e) {
            // FeignException：Feign 的异常基类。
            //   HTTP 4xx/5xx 抛它本身；超时、连接失败抛 RetryableException，而它是它的子类，
            //   所以这一个 catch 能同时接住"管道报错"和"管道没答"
            // 这里抛 503 而不是 409：管道没答属于"下游不健康"，不是你操作错了
            throw new BizException(503, "无法获取管道状态");
        }

        // 在这里写一个 if，判"答复本身可不可信"。三个条件都要判，任一成立就抛：
        //   ① response 是不是 null
        //   ② response.getCode() 是不是 1（1 才表示业务成功）
        //        注意 getCode() 返回 Integer，可能是 null，
        //        所以不能写 getCode() == 1，要用 Integer.valueOf(1).equals(...)
        //   ③ response.getData() 是不是 null
        // 成立就 throw new BizException(503, "管道未返回有效状态")
        // 为什么是 503：code != 1 是管道回了业务失败，data 为 null 是它没给状态对象，
        //   两种都算"拿不到可信状态"，属于下游问题，不是你操作错
        //
        // 这个 if 不能省 —— 省了的话，下一行 response.getData() 就会空指针
        // ───────────────────────────────────────────────────────────────────
        if (response == null || !Integer.valueOf(1).equals(response.getCode()) || response.getData() == null) {
            throw new BizException(503, "无法获取管道状态");
        }

        // runtime：管道状态对象，类型 PipelineVO。两个字段要用：
        //   status      —— String，STOPPED / INITIALIZING / RUNNING / ERROR
        //   initialized —— Boolean（包装类型，可能是 null），首次全量做完了没
        PipelineVO runtime = response.getData();

        //   ① runtime.getStatus() 是不是 null
        //   ② runtime.getInitialized() 是不是 null
        // 任一为 null → throw new BizException(503, "管道状态或初始化结果未知")
        //
        // 为什么必须先判 null：getInitialized() 返回 Boolean（包装类型），
        //   null 的时候直接拿去判断（!xxx）会拆箱，抛空指针
        // 为什么 null 抛 503、false 抛 409：
        //   null  = "不知道做完了没" → 服务数据不完整，503
        //   false = "确定没做完"     → 状态不允许，你该去启动，409
        //   两种意思完全不同，不能合并成一个判断
        // ───────────────────────────────────────────────────────────────────
        if (runtime.getStatus() == null || runtime.getInitialized() == null) {
            throw new BizException(503, "管道状态或初始化结果未知");
        }

        // 第三层：状态对不对。不是 STOPPED 就说明采集还在写 ES，
        //   这时候比出来的差异下一秒就作废，所以直接 409，让用户先去停
        if (!"STOPPED".equals(runtime.getStatus())) {
            throw new BizException(409, "请先停止采集");
        }

        // 第四层：首次全量的进度。没做完时 ES 是半成品，
        //   比出来的差异绝大多数是"全量还没写到"造成的假差异，修了也会被覆盖
        if (!runtime.getInitialized()) {
            throw new BizException(409, "请先完成首次全量同步");
        }

        // 第五层：调度这边的两个依赖。
        //   sourceJdbcTemplate —— 读 MySQL 源表；syncDiffMapper —— 写差异表。
        //   这两个检查放这里，是因为 repair() 也要用它们，放共用方法里两边都受益
        if (sourceJdbcTemplate == null || syncDiffMapper == null) {
            throw new BizException(503, "请使用 local 配置连接商品库和管理库");
        }
    }

    /**
     * 一条商品的双边表示。
     *
     * documentId：对齐两边时用的键。
     *   MySQL 侧取 t_product.id 转成字符串（如 "1"）
     *   ES 侧取文档的 _id（如 "1"）
     *   两边都是字符串，才能直接拿来当 Map 的 key
     *
     * product：实际存的五个字段（id / name / price / status / updated_at）。
     *   ES 侧保留文档内容里的 id 原值，不拿 _id 去覆盖 ——
     *   这样谁把内容里的 id 改错了，比较时也能查出来。
     *
     * record 是 Java 16 的新写法，一行等于"不可变字段 + 全参构造 + equals/hashCode/toString"。
     * 注意访问器没有 get 前缀：用的时候写 row.documentId()，不是 row.getDocumentId()。
     */
    private record ProductRow(String documentId, ProductVO product) {}

    /**
     * 一件商品参加比较时使用的五个字段。
     *
     * 和 ProductVO 的区别：ProductVO 是"读进来时"的形状（可能是各种写法），
     *   CompareProduct 是"归一化之后"的形状（同一个值只有一种写法）。
     *   4 号就是拿两边归一化后的结果对着比，比出来的才可信。
     *
     * 字段对应：
     *   id        ← product.getId()，字符串。它是"内容里写的 id"，
     *               和 documentId（Map 的键）分开，用来发现内容被改错的情况
     *   name      ← product.getName()，原样
     *   price     ← normalizePrice(product.getPrice())，归一化后的金额字符串
     *   status    ← product.getStatus()，Integer，原样
     *   updatedAt ← normalizeTime(product.getUpdatedAt())，归一化成 UTC 瞬时
     *
     * 注意访问器同样没有 get 前缀：用的时候写 compare.id()，不是 compare.getId()。
     */
    private record CompareProduct(
        String id, String name, String price, Integer status, String updatedAt
    ) {}


    /**
     * 从 MySQL 读商品，最多读 1001 条。
     *
     * 为什么是 1001 不是 1000：多读的这 1 条是探针。
     *   拿到 1001 条 → 真实数量超过 1000 → 400 拒绝，不比
     *   拿到 ≤1000 条 → 全都在手里了，可以放心比
     *
     * @return 每条商品的双边表示，按 id 升序
     * @throws BizException 503 = 读库失败；400 = 商品超过 1000 条
     */
    private List<ProductRow> readMysqlProducts() {
        try {
            // sourceJdbcTemplate：连源库的 JdbcTemplate，第五层已保证它非 null
            // SELECT_PRODUCT 结尾是 "...FROM t_product"，这里拼 " ORDER BY id LIMIT ?"
            //   开头那个空格不能省，否则拼出 "t_productORDER BY"
            // ORDER BY id 让每次读出来的顺序一致，出问题时好对照
            // LIMIT ? 的 ? 由最后一个参数填：MAX_PRODUCTS + 1 = 1001 「最多取 1001 行」
            List<ProductRow> products = sourceJdbcTemplate.query(
                SELECT_PRODUCT + " ORDER BY id LIMIT ?",
                // RowMapper：把 ResultSet 的一行翻译成一个对象，Spring 每行调一次
                // 用匿名类不用 lambda，一行一行看得见
                new RowMapper<ProductRow>() {
                    /**
                     * @param rs     当前这一行，游标已经停在上面
                     * @param rowNum 行号，从 0 开始。这里用不到，但签名要求必须有
                     * @return 这一行商品的双边表示
                     */
                    @Override
                    public ProductRow mapRow(ResultSet rs, int rowNum) throws SQLException {
                        // mapMysqlProduct：把一行转成 ProductVO，6 号的单条修复查询也复用它
                        ProductVO product = mapMysqlProduct(rs);
                        // documentId 取商品自己的 id（字符串形式），与 ES 的 _id 对齐
                        return new ProductRow(product.getId(), product);
                    }
                },
                // 变长参数，Spring 按顺序填进 SQL 里的 ?。int 会自动装箱成 Integer
                MAX_PRODUCTS + 1
            );

            // 拿到 1001 条就说明超限，抛 400 退出
            requireWithinLimit("MySQL", products.size());
            return products;
        } catch (DataAccessException e) {
            // DataAccessException：Spring 把所有 JDBC 异常统一包成这一类
            //   （连不上、SQL 语法错、超时都在里面）
            // 先把这个原始异常打进日志。不打的话排错时只能看到"读取失败"四个字，
            //   分不清是密码错、表不存在还是连不上 —— 环境变量漏配那次就是这么被藏住的
            log.error("读取 MySQL 商品失败", e);

            // 抛 503 不抛 500：读不到源库是"下游不健康"，不是代码 bug
            throw new BizException(503, "读取 MySQL 商品失败");
        }
    }

    /**
     * 把 MySQL 的一行转成 ProductVO。
     *
     * 单独抽出来是因为 6 号的单条修复查询也要用，塞进 RowMapper 里就复用不了。
     *
     * @param rs 当前行的结果集
     * @return 五个字段都填好的 ProductVO
     * @throws SQLException 取列失败时由 JDBC 抛出
     */
    private ProductVO mapMysqlProduct(ResultSet rs) throws SQLException {
        ProductVO product = new ProductVO();

        // id：bigint，转成字符串。ES 的 _id 也是字符串，两边才能直接比
        product.setId(rs.getString("id"));

        // name：varchar(100)，直接取字符串
        product.setName(rs.getString("name"));

        // price：decimal(10,2)。
        //   用 getBigDecimal 不用 getString：decimal 按数值取才准
        //   toPlainString() 保证不出现科学计数法（88.88 不会写成 8.888E+1）
        //   最后存成字符串，因为 ES 那边 price 是 keyword，存的就是 "88.88"
        BigDecimal price = rs.getBigDecimal("price");
        product.setPrice(price == null ? null : price.toPlainString());

        // status：int。用 getObject(..., Integer.class) 能区分"没值"和"值是 0"
        product.setStatus(rs.getObject("status", Integer.class));

        // updated_at：datetime 是不带时区的本地时间。
        //   先按 LocalDateTime 取，再给它贴一个时区偏移：
        //     2026-11-21T22:13:35  +  Asia/Shanghai  →  2026-11-21T22:13:35+08:00
        //   这个字符串必须和 ES 里存的一字不差，否则 4 号会误判成值不一致
        LocalDateTime updatedAt = rs.getObject("updated_at", LocalDateTime.class);
        if (updatedAt != null) {
            // sourceTimeZone：任务配置里的时区名，默认 Asia/Shanghai
            ZoneId zone = ZoneId.of(taskProperties.getSourceTimeZone());
            product.setUpdatedAt(updatedAt.atZone(zone).toOffsetDateTime().toString());
        }

        return product;
    }

    /**
     * 从 ES 读商品，最多读 1001 条。
     *
     * 和 MySQL 侧对称：同样多读 1 条当探针，超了就 400。
     * 这里防的是"ES 只返回一部分命中却被当成全量"，那会让
     * 4 号把压根没读到的商品全判成 MISSING_IN_ES，然后白修一遍。
     *
     * @return 每条商品的双边表示，documentId 取文档的 _id
     * @throws BizException 503 = 索引没配 / 搜索不完整 / 读文档失败；400 = 超过 1000 条
     */
    private List<ProductRow> readEsProducts() {
        // index：目标索引名，默认 synchron-product
        String index = taskProperties.getTargetIndex();
        if (index == null || index.isBlank()) {
            throw new BizException(503, "未配置商品索引");
        }

        // SearchSourceBuilder：描述"这次搜索要什么"
        //   matchAllQuery()：不按条件筛，全都要 —— 因为要比的是全量
        //   size(MAX_PRODUCTS + 1)：同样多要 1 条当探针
        SearchSourceBuilder source = new SearchSourceBuilder()
            .query(QueryBuilders.matchAllQuery())
            .size(MAX_PRODUCTS + 1);

        // SearchRequest：一次搜索 = 打到哪个索引 + 用哪套条件
        SearchRequest request = new SearchRequest(index).source(source);

        try {
            // RequestOptions.DEFAULT：默认请求选项，超时和请求头都走客户端配置
            SearchResponse response = esClient.search(request, RequestOptions.DEFAULT);

            // 两道完整性检查，任何一道不过都不许比：
            //   isTimedOut()        —— 搜索超时，可能只扫了一部分分片，结果不全
            //   getFailedShards()>0 —— 有分片查询失败，缺的那块不在结果里
            // 这两种情况下的结果都不能当"全量"，否则差异全是假的
            if (response.isTimedOut() || response.getFailedShards() > 0) {
                throw new BizException(503, "ES 搜索未完整成功，无法检查差异");
            }

            // hits：这次搜索真正命中的文档数组
            SearchHit[] hits = response.getHits().getHits();

            // 命中 1001 条 → 超限，400 退出。和 MySQL 侧同一个判据
            requireWithinLimit("ES", hits.length);

            List<ProductRow> products = new ArrayList<>();
            for (SearchHit hit : hits) {
                // getSourceAsString()：文档 _source 的原始 JSON 文本
                //   如果索引关掉了 _source，这里是 null，属于不完整数据
                String json = hit.getSourceAsString();
                if (json == null || json.isBlank()) {
                    throw new BizException(503, "ES 商品缺少文档内容，ID：" + hit.getId());
                }

                // objectMapper：把 JSON 文本按 ProductVO 的字段还原成对象
                //   updated_at 这个下划线字段名，靠 ProductVO 上的 @JsonProperty 对上
                ProductVO product = objectMapper.readValue(json, ProductVO.class);
                if (product == null) {
                    throw new BizException(503, "无法读取 ES 商品内容，ID：" + hit.getId());
                }

                // documentId 用文档 _id，不用 product.getId()
                //   这一条是关键：万一内容里的 id 被谁改错了，
                //   documentId 仍是真实的 _id，4 号就能发现"这个文档装错了商品"
                products.add(new ProductRow(hit.getId(), product));
            }
            return products;

        } catch (IOException | ElasticsearchException e) {
            // IOException：网络层（连接断、超时、读响应失败），
            //             readValue 的 JSON 解析错也在这类里
            // ElasticsearchException：ES 服务端拒绝（索引不存在、mapping 冲突）
            // 先打原始异常进日志，理由和 MySQL 侧一样：不打就只有一句"读取失败"
            log.error("读取 ES 商品失败", e);

            // 两种都不是"你操作错了"，统一 503
            throw new BizException(503, "读取 ES 商品失败");
        }
    }

    /**
     * 某一侧商品数超过首版检查范围时，直接拒绝。
     *
     * @param source 哪一边，用来拼提示语（"MySQL" 或 "ES"）
     * @param size   实际拿到的条数
     * @throws BizException 400 表示"数据量超出本版能处理的范围"，不是你操作错
     */
    private void requireWithinLimit(String source, int size) {
        if (size > MAX_PRODUCTS) {
            throw new BizException(400, source + " 商品超过 1000 条，暂不支持检查");
        }
    }

    /**
     * 让 11.10 和 11.1 这样的金额以相同形式参加比较。
     *
     * 为什么需要归一化：MySQL 的 price 是 decimal(10,2)，取出来固定两位小数；
     *   ES 那边是 keyword，存的是什么全看写入的人。谁手工塞了 "88.880"，
     *   直接比字符串就会判成"值不一致"。
     *
     * 为什么用 toPlainString 不用 toString：
     *   toString 在大数上会变成科学计数法 —— 1000.00 会写成 "1E+3"。
     *   虽然两侧都走同一个方法、结果仍然一致，但 detail 里写 "1E+3" 没人看得懂，
     *   而 detail 的全部价值就是给人看懂。
     *
     * @param value 原始金额字符串，可能是 null
     * @return 去掉尾随零后的普通十进制字符串；null 原样返回；解析不了的也原样返回
     */
    private String normalizePrice(String value) {
        if (value == null) {
            return null;
        }

        try {
            // stripTrailingZeros：去掉末尾无意义的 0，"88.880" 变 "88.88"，"11.10" 变 "11.1"
            // toPlainString：保证输出是普通十进制，不出现 1E+3 这种写法
            return new BigDecimal(value).stripTrailingZeros().toPlainString();
        } catch (NumberFormatException e) {
            // ES 里如果存了非数字（"待定"、"88元"之类），解析不了就原样留着 ——
            // 让它以"字面不同"的形式出现在差异里，而不是让整个检查崩掉
            return value;
        }
    }

    /**
     * 将带时区的时间转成同一个时间点，消除 Z 和 +08:00 的写法差异。
     *
     * 举例：同一个时刻的两种写法
     *   "2026-11-21T22:13:35+08:00"  →  "2026-11-21T14:13:35Z"
     *   "2026-11-21T14:13:35Z"       →  "2026-11-21T14:13:35Z"
     *   两条都变成第二种，字符串比对才等价于"时刻比对"。
     *
     * 为什么转 Instant：Instant 是"绝对时间点"，跟你写在哪个时区无关。
     *   转成它之后，任何时区写法都会被压成同一个 UTC 字符串。
     *
     * @param value 原始时间字符串，可能是 null
     * @return UTC 瞬时字符串；null 原样返回；解析不了的也原样返回
     */
    private String normalizeTime(String value) {
        if (value == null) {
            return null;
        }

        try {
            // OffsetDateTime.parse：解析带偏移量的时间，"2026-11-21T22:13:35+08:00" → 带 +08:00 的对象
            // toInstant()：把它变成绝对时间点，丢掉"哪个时区写的"这层信息
            // toString()：输出标准 UTC 形式 "2026-11-21T14:13:35Z"
            return OffsetDateTime.parse(value).toInstant().toString();
        } catch (DateTimeParseException e) {
            // 不带偏移量的时间（"2026-11-21T22:13:35"）解析不了，原样留着，
            //   让它以"字面不同"的形式进差异，而不是让检查崩掉
            return value;
        }
    }

    /**
     * 把一侧的商品列表按位置建成 Map，方便另一侧按同一个 ID 查过来。
     *
     * 键放什么：documentId
     *   MySQL 侧它是 product.getId()，ES 侧它是 _id。
     *   注意不能用 product.getId() 当键 —— 内容里的 id 可能是错的，
     *   拿它当键会把"装错商品的文档"配到别人身上，4 号就查不出脏数据了。
     *
     * 值放什么：CompareProduct，五个字段都已经归一化
     *   归一化必须在"装 Map 的时候"做，不能等到比较时再做：
     *   延迟到比较时，很容易只归一化其中一边，另一边漏掉，差异就判错了。
     *
     * @param rows 一侧的商品，来自 readMysqlProducts() 或 readEsProducts()
     * @return 键是 documentId，值是归一化后的五个字段
     * @throws BizException 503 = 同一侧出现了重复的 documentId
     */
    private Map<String, CompareProduct> buildProductMap(List<ProductRow> rows) {

        // 新建一个 Map，类型是 Map<String, CompareProduct>，变量名 result。
        // 要用 LinkedHashMap 不用 HashMap：LinkedHashMap 会保住插入顺序，
        //   将来输出差异时能照着读进来的顺序对回去，排查问题时好认。
        Map<String, CompareProduct> result = new LinkedHashMap<>();

        // 用增强 for 遍历 rows，每一条做四件事：
        //   ① 取出这条的 ProductVO（用 row.product()），再取出它的 documentId（用 row.documentId()）
        //   ② 拼一个 CompareProduct，五个字段这么填：
        //        第一个 id        ← product.getId()
        //        第二个 name      ← product.getName()
        //        第三个 price     ← normalizePrice(product.getPrice())
        //        第四个 status    ← product.getStatus()
        //        第五个 updatedAt ← normalizeTime(product.getUpdatedAt())
        //      只有 price 和 updatedAt 过归一化方法，另外三个原样放 ——
        //      因为另外三个"同一个值本来就只有一种写法"，没有什么可压的。
        //   ③ 把这个 CompareProduct 装进 Map，键用 row.documentId()，值就是刚拼好的对象
        //   ④ 装的时候要顺手判一下"这个键前面是不是已经出现过"，见过就抛：
        //        throw new BizException(503, "读取到重复的商品 ID：" + 那个 documentId)
        //      提示：Map 里有 putIfAbsent(键, 值) 这个方法，它返回 null 说明这个键之前没有，
        //            返回非 null 说明这个键已经在里面了 —— 用返回值判重复，不用另外写 containsKey。
        for (ProductRow row : rows){
            String documentId = row.documentId();
            ProductVO product = row.product();
            CompareProduct compareProduct = new CompareProduct(
                    product.getId(),
                    product.getName(),
                    normalizePrice(product.getPrice()),
                    product.getStatus(),
                    normalizeTime(product.getUpdatedAt())
            );
            if (result.putIfAbsent(documentId, compareProduct) != null) {
                throw new BizException(503, "读取到重复的商品 ID：" + documentId);
            }
        }

        // 循环结束后把 result 返回出去。
        // ─────────────────────────────────────────────────────────────────
        return result;
    }

    /**
     * 双向比较，找出 ES 缺失、内容不同和 ES 多余的商品。
     *
     * 为什么必须两遍：Map 只能"拿一个键去查对面有没有"，不能"列出对面有哪些我没见过的键"。
     *   第一遍从 MySQL 出发，能查出 MISSING_IN_ES 和 VALUE_MISMATCH；
     *   但 EXTRA_IN_ES 的定义是"ES 有、MySQL 没有" —— MySQL 那边压根没有这个键，
     *   遍历 MySQL 时这一轮循环根本走不到它，所以永远查不出来。
     *   必须换方向从 ES 出发走第二遍。
     *
     * @param mysql MySQL 侧的 Map，键是 documentId
     * @param es    ES 侧的 Map，键是 documentId
     * @return 三类差异的列表
     */
    private List<SyncDiff> findDifferences(Map<String, CompareProduct> mysql, Map<String, CompareProduct> es) {

        // differences：攒差异用的列表。一条差异一个 SyncDiff 对象，最后整个返回给 check()
        List<SyncDiff> differences = new ArrayList<>();

        // ── 第一遍：拿 MySQL 的清单，逐条去 ES 里对 ──────────────────────────
        //
        // 遍历 mysql 的「键 + 值」。要一次拿到两头，就用 Map.Entry 那种遍历：
        //   写的时候是 for (Map.Entry<String, CompareProduct> entry : mysql.entrySet())
        //   里面用 entry.getKey() 取键、entry.getValue() 取值。
        // 为什么不用 keySet() 再 get(key)：那是"先翻一遍名单，再按名字查一次"，白多一次查找。
        //
        // 每一轮做四步：
        //   ① 取键（String）存成 documentId，取值（CompareProduct）存成 mysqlProduct
        //   ② 拿 documentId 去 es 里查对面那条，存成 esProduct
        //   ③ esProduct 是 null → ES 没这条文档，判 MISSING_IN_ES
        //        用 newDifference(documentId, "MISSING_IN_ES", "MySQL 有商品，ES 缺少这条文档")
        //        拼出来 add 进 differences
        //   ④ esProduct 不是 null → 判内容一不一样，用 mysqlProduct.equals(esProduct)
        //        false（不一样）→ 判 VALUE_MISMATCH
        //             detail 写 "不同字段：" 后面拼 changedFields(mysqlProduct, esProduct)
        //        true（一样）   → 什么都不做
        //
        // ③ 和 ④ 必须是 if / else if 的"二选一"，不能写成两个独立的 if。
        //   写成两个独立 if 的后果：esProduct 为 null 的那条会先被记成 MISSING_IN_ES，
        //   紧接着又会走进第二个 if 去比内容 —— 而 record 的 equals 拿到 null 是返回 false
        //   而不是报错，于是同一条脏数据被记成 MISSING_IN_ES + VALUE_MISMATCH 两条。
        //   不崩，只是静默算错，这种错最难发现。
        // ─────────────────────────────────────────────────────────────────
        for (Map.Entry<String, CompareProduct> entry : mysql.entrySet()){
            // ① 这一对里"位置"那半边：MySQL 的 product.id 转成的字符串
            String documentId = entry.getKey();
            // ① 这一对里"内容"那半边：五个字段已经归一化过的商品
            CompareProduct mysqlProduct = entry.getValue();
            // ② 拿这个位置去 ES 侧取值：取不到就是 null
            CompareProduct esProduct = es.get(documentId);
            // ③ 取不到 → ES 里根本没这条文档
            if (esProduct == null){
                differences.add(newDifference(documentId, "MISSING_IN_ES", "MySQL 有商品，ES 缺少这条文档"));
            }
            // ④ 取到了但内容对不上 → 值不一致
            else if (!mysqlProduct.equals(esProduct)){
                differences.add(newDifference(documentId, "VALUE_MISMATCH", "不同字段：" + changedFields(mysqlProduct, esProduct)));
            }
            // ④ 取到了且内容一样 → 什么都不做，这条目录是干净的
        }

        // ── 第二遍：反过来，拿 ES 的键去 MySQL 里对 ────────────────────────────
        //
        // 遍历 es 的键集合（这里只要键，ES 那边的内容已经不用再取了）。
        //   每个键做一件事：问 MySQL 有没有这个键，用 mysql.containsKey(documentId)
        //   没有 → ES 多了一条 MySQL 没有的商品，判 EXTRA_IN_ES
        //          用 newDifference(documentId, "EXTRA_IN_ES", "ES 有文档，MySQL 没有这件商品")
        //          拼出来 add 进 differences
        //   有   → 什么都不做，第一遍已经处理过它了
        // ─────────────────────────────────────────────────────────────────
        for (String documentId : es.keySet()){
            // 拿 ES 的每个位置去问 MySQL：这个键在不在
            if (!mysql.containsKey(documentId)){
                // 不在 → 这条文档是 ES 多出来的
                differences.add(newDifference(documentId, "EXTRA_IN_ES", "ES 有文档，MySQL 没有这件商品"));
            }
            // 在 → 第一遍已经处理过它了
        }

        return differences;
    }

    /**
     * 在一个短事务里替换任务 1 的差异清单。
     *
     * 为什么必须"整体替换"不能"追加"：sync_diff 的语义是"最近一次完整检查的差异"。
     *   追加的话，上一轮已经修好、这一轮已经一致的商品，那些旧记录会永远留在表里，
     *   6 号每次都会去修一批早就不存在的问题。
     *
     * 为什么必须一个事务：先 DELETE 再逐条 INSERT。
     *   插到一半失败又没有事务，表里就是"旧的删了、新的只插了几条"的残缺状态，
     *   比空表更难判断 —— 你分不清这几条是"本次全部差异"还是"本次差异的一半"。
     *
     * 为什么调用点必须在两次读取之后：读取失败时 check() 直接抛异常走掉，
     *   走不到这里，表里的旧清单就原封不动 —— 这就是"读取失败不清空"。
     *
     * @param differences 4 号算出来的差异列表，可以为空（空 = 这次没发现差异）
     */
    private void replaceDifferences(List<SyncDiff> differences) {

        // transactionManager：事务管理器，类型 PlatformTransactionManager。
        //   Spring Boot 配好管理库的 DataSource 之后会自动提供一个，这里直接注入
        // TransactionTemplate：Spring 的事务模板，把"一整段代码"包进一个事务。
        //   每次 new 一个没问题，它是轻量对象，不自带状态
        TransactionTemplate transaction = new TransactionTemplate(transactionManager);

        try {
            // execute：开事务 → 执行回调 → 提交。
            //   回调里抛 RuntimeException 就回滚，并把异常原样往外抛
            // TransactionCallbackWithoutResult：不带返回值的回调抽象类。
            //   用匿名类不用 lambda，一行一行看得见。
            //   它的抽象方法是 protected 的 doInTransactionWithoutResult，所以在子类里覆盖
            transaction.execute(new TransactionCallbackWithoutResult() {
                /**
                 * @param status 事务状态，类型 TransactionStatus。
                 *               可以调 setRollbackOnly() 主动标记回滚，这里用不到 ——
                 *               抛异常就已经能回滚了
                 */
                @Override
                protected void doInTransactionWithoutResult(TransactionStatus status) {

                    // 第一步：删掉这个任务上一次的整份清单。
                    //   QueryWrapper 用字符串列名 "task_id" 当条件，不用方法引用。
                    //   "task_id" 是 sync_diff 表里的真实列名（实体字段 taskId 靠驼峰转下划线对上）。
                    //   删 0 行也算成功 —— 第一次检查时表本来就是空的
                    syncDiffMapper.delete(
                        new QueryWrapper<SyncDiff>().eq("task_id", TASK_ID)
                    );

                    // 第二步：把这一次算出来的差异逐条插进去。
                    //   differences 为空时不进循环，只执行了上面那条 DELETE —— 表被清空，这是正确结果
                    for (SyncDiff diff : differences) {
                        // insert：MyBatis-Plus 的插入，返回数据库实际插进去的行数（正常是 1）。
                        //   不是 1 就当失败处理，抛出去让事务回滚，刚才那条 DELETE 也一起撤掉。
                        //   这里抛的是 BizException，它继承 RuntimeException，
                        //   所以 TransactionTemplate 认得出这是"该回滚"的异常
                        int inserted = syncDiffMapper.insert(diff);
                        if (inserted != 1) {
                            // 把实际返回值一起打出来 —— 只说"没插进去"看不出到底是返回了 0 还是 2
                            log.error("差异记录没能写进库：documentId={}，数据库返回 {} 行", diff.getDocumentId(), inserted);
                            throw new BizException(503, "保存本次差异失败");
                        }
                    }
                }
            });
        } catch (DataAccessException | TransactionException e) {
            // DataAccessException：数据库层失败（连不上、SQL 错、约束冲突），unchecked
            // TransactionException：事务本身失败（提交失败、超时），checked，由 execute 声明抛出
            // 两种都属于"我这边存不进去"，不是你操作错，统一 503
            // 先把原始异常打进日志 —— 不打的话排错时只能看到"保存失败"四个字。
            //   最后一个参数传 e：logback 认得出它是 Throwable，会把完整堆栈打出来
            //   （异常类型、消息、调用栈、Caused by），不只是一句话
            //   前面补本次待写入的条数：光有堆栈时，看到一条 SQL 报错也说不清是第几条、规模多大
            log.error("保存本次差异失败，本次待写入 {} 条", differences.size(), e);

            // 注意：上面那个 BizException 不会被这里接住 —— 它不是 DataAccessException 的子类，
            //   会直接冒到 GlobalExceptionHandler 的 business(BizException) 分支，
            //   变成 HTTP 503 + "保存本次差异失败"。文案反而更精确，所以不额外包一层
            throw new BizException(503, "保存本次差异失败，无法更新差异清单");
        }

    }

    /**
     * 列出两边商品中具体哪些字段不同，并且把两边的原值都带上。
     *
     * 为什么带上值：detail 是给人看的。
     *   只写 "不同字段：price"，看的人知道价格不一致，但分不清是 88.88 对 99.99（脏数据），
     *   还是 88.88 对 88.88（归一化没生效，是代码 bug）。带上值才能一眼分开这两种。
     *
     * detail 列是 varchar(1000)，五个字段全带上约 400 字符，装得下。
     *
     * @param mysql MySQL 侧的商品（已归一化）
     * @param es    ES 侧的商品（已归一化）
     * @return 形如 "price（MySQL=88.88，ES=99.99）" 的说明，多个字段用 "；" 隔开
     */
    private String changedFields(CompareProduct mysql, CompareProduct es) {
        List<String> fields = new ArrayList<>();

        // 逐个字段比。用 Objects.equals 不用 ==：
        //   == 比的是"是不是同一个对象"。两个值相同的 Integer 完全可能是两个对象
        //   （Integer 只缓存 -128~127，超出范围每次装箱都是新对象），用它判等会漏判。
        //   Objects.equals 先判 null 再调 equals，两头都安全。
        if (!Objects.equals(mysql.id(), es.id())) {
            fields.add("id（MySQL=" + mysql.id() + "，ES=" + es.id() + "）");
        }
        if (!Objects.equals(mysql.name(), es.name())) {
            fields.add("name（MySQL=" + mysql.name() + "，ES=" + es.name() + "）");
        }
        if (!Objects.equals(mysql.price(), es.price())) {
            fields.add("price（MySQL=" + mysql.price() + "，ES=" + es.price() + "）");
        }
        if (!Objects.equals(mysql.status(), es.status())) {
            fields.add("status（MySQL=" + mysql.status() + "，ES=" + es.status() + "）");
        }
        if (!Objects.equals(mysql.updatedAt(), es.updatedAt())) {
            fields.add("updated_at（MySQL=" + mysql.updatedAt() + "，ES=" + es.updatedAt() + "）");
        }

        // String.join：把列表用指定分隔符拼成一个字符串。
        //   分隔符用 "；" 不用 ", "：值里本身可能带逗号，逗号会和分隔符混在一起分不清
        return String.join("；", fields);
    }

    /**
     * 组装一条待修复记录。差异记录的 ID 不在这里填。
     *
     * @param documentId 商品的键（MySQL 的 product.id 或 ES 的 _id）
     * @param type       MISSING_IN_ES / VALUE_MISMATCH / EXTRA_IN_ES
     * @param detail     给人看的说明，可以为 null
     * @return 除 id 以外字段都填好的 SyncDiff
     */
    private SyncDiff newDifference(String documentId, String type, String detail) {
        SyncDiff diff = new SyncDiff();

        // taskId：固定任务号。这一列 NOT NULL 无默认值，不设直接插入报错；
        //   5 号整体替换时还要靠它删旧记录（DELETE FROM sync_diff WHERE task_id = 1）
        diff.setTaskId(TASK_ID);

        // documentId：差异落在哪一件商品上。6 号修复时拿它去定位
        diff.setDocumentId(documentId);

        // diffType：三类之一。6 号靠它决定"该 INDEX 还是该 DELETE"
        diff.setDiffType(type);

        // detail：为什么判成差异。可以为 null，但能填就填 —— 这是排查的唯一线索
        diff.setDetail(detail);

        // repaired：0 = 还没修。6 号真写成功之后才改成 1
        diff.setRepaired(0);

        // id 不设置：sync_diff.id 是 AUTO_INCREMENT，插入时由数据库生成
        return diff;
    }

    /**
     * S-05 接口：处理任务 1（本项目唯一的同步任务）名下、还没修好的差异。
     *
     * 三段：读清单 → 逐条处理 → 汇总返回。
     * 一条失败不影响其他条：单条失败通常是自己这条的问题（商品 ID 非法、ES 拒绝写入），
     *   别的条照样能修。整批连坐会让一条脏数据拖住所有差异。
     *
     * @return RepairVO —— 本接口的返回对象，com.synchron.model.vo.RepairVO，
     *         只有两个 Integer 字段：succeeded（成功条数）、failed（失败条数）
     */
    @Override
    public RepairVO repair() {
        // 五道前置检查：管道状态能不能拿到、status 和 initialized 有没有 null、
        //   采集是不是 STOPPED、首次全量做完没、sourceJdbcTemplate 和 syncDiffMapper 在不在。
        // 本类的共用方法，check() 和 repair() 都调它。
        // 不调会 NPE：这两个字段都是 @Autowired(required = false)，没走 local 配置时是 null。
        requireReadyForMaintenance();

        // ── 第 ① 段：把还没修好的差异读出来 ─────────────────────────────────
        // pending：本次要处理的差异，只装 repaired = 0 的。空列表是正常结果，说明已经全修完
        List<SyncDiff> pending;
        try {
            // 三个条件：限定任务、只取未修、按主键升序（顺序稳定，方便对着日志一条条查）
            // 列名写字符串，不用 lambdaQuery，也不用 SyncDiff::getXxx
            pending = syncDiffMapper.selectList(new QueryWrapper<SyncDiff>()
                .eq("task_id", TASK_ID)
                .eq("repaired", 0)
                .orderByAsc("id"));
        } catch (DataAccessException e) {
            // 读不出表 = 依赖坏了，503 让调用方重试；堆栈进日志才分得清是连接问题还是 SQL 问题
            log.error("读取待修差异失败", e);
            throw new BizException(503, "读取待修差异失败");
        }

        // 两个计数器：succeeded 真修成功的条数，failed 没能确认修好的条数，都是 int
        int succeeded = 0;
        int failed = 0;

        // ── 第 ② 段：一条一条交给 7 号去修 ───────────────────────────────────
        for (SyncDiff diff : pending) {
            try {
                // 单条处理：查源库 → 定动作 → 发管道 → 成功才标 repaired=1（7 号实现）
                repairOne(diff);
                succeeded++;
            } catch (BizException e) {
                // 单条失败不中断整批：差异 ID 定位表里哪一行，商品 ID 定位是哪件货，两个都要打
                log.warn("修复差异失败，差异ID={}，商品ID={}", diff.getId(), diff.getDocumentId(), e);
                failed++;
            }
        }

        // 汇总返回。setSucceeded / setFailed 是 Lombok @Data 生成的 setter
        RepairVO result = new RepairVO();
        result.setSucceeded(succeeded);
        result.setFailed(failed);
        return result;
    }

    /**
     * 处理一条差异：重查源库 → 决定动作 → 发给管道 → 成功才标 repaired=1。
     *
     * 三关都过才算成功：请求被受理 → 管道确认写进去了 → 标记落库了。
     * 任何一关不过，repaired 保持 0，这条留给下次 repair 再处理。
     * 重试是安全的：INDEX 是固定 _id 的整份覆盖，DELETE 对不存在的文档也不报错。
     *
     * @param diff 一条待修的差异，SyncDiff 类型，来自 sync_diff 表，
     *             六个字段（id / taskId / documentId / diffType / detail / repaired）都已读好
     */
    private void repairOne(SyncDiff diff) {
        // item：这一条要发给管道的指令。
        //   documentId 从差异行里取；动作（INDEX 还是 DELETE）由 buildRepairItem 重查源库决定，
        //   不拿 detail 里的旧值当商品内容。
        RepairItemDTO item = buildRepairItem(diff.getDocumentId());

        // response：管道返回的 Result。code=1 表示请求被受理，data 里装 RepairVO 计数
        Result<RepairVO> response;
        try {
            // 每次只发一条：返回的 succeeded/failed 才能和这条差异一对一，不会混
            response = pipelineClient.repair(List.of(item));
        } catch (FeignException e) {
            // Feign 层失败：连不上、超时、对端 409/503。这一条算未确认，交给上层计 failed
            throw new BizException(503, "调用 P-04 失败，HTTP 状态：" + e.status());
        }

        // ── 第 ① 段：确认这次请求本身是成功的 ───────────────────────────────
        if (response == null || !Integer.valueOf(1).equals(response.getCode()) || response.getData() == null) {
            throw new BizException(503, "P-04 没有返回有效结果");
        }

        // ── 第 ② 段：确认这一件商品真的写进去了 ──────────────────────────────
        RepairVO counts = response.getData();
        if (!Integer.valueOf(1).equals(counts.getSucceeded()) || !Integer.valueOf(0).equals(counts.getFailed())) {
            throw new BizException(503, "P-04 未确认这件商品修复成功");
        }

        // ── 第 ③ 段：ES 确认好了，才把 repaired 从 0 改成 1 ─────────────────
        int updated;
        try {
            updated = syncDiffMapper.update(
                new UpdateWrapper<SyncDiff>()
                    .eq("id", diff.getId())
                    .eq("task_id", TASK_ID)
                    .eq("repaired", 0)
                    .set("repaired", 1)
            );
        } catch (DataAccessException e) {
            // 更新失败是这一条的事，抛业务异常交给上层计 failed
            // BizException 不带原始异常，所以真因必须自己打进日志
            log.error("保存修复标记失败，差异ID={}", diff.getId(), e);
            throw new BizException(503, "ES 已经改好了，但标记没落库");
        }

        if (updated != 1) {
            throw new BizException(503, "ES 已经改好了，但标记没落库");
        }

    }


    /**
     * 用源库当前的数据，决定这一条差异该覆盖写入还是删除。
     *
     * 为什么必须重查源库，不能拿 sync_diff.detail 顶替：
     *   detail 是给人看的说明，形如 "不同字段：price（MySQL=99.99，ES=22.99）"，
     *   它只包含"有差异的那几个字段"，name 和 status 根本不在里面 —— 而写 ES 是整份覆盖，五个字段都要。
     *   更要命的是它记的是"检查那一刻"的值，不是"现在"的值。
     *   拿旧值写进 ES，ES 停旧值上，表里却标成已修复，比不修更糟。
     *
     * @param documentId 差异落在哪件商品上，String，来自 sync_diff.document_id
     * @return RepairItemDTO —— com.synchron.model.dto.RepairItemDTO，
     *         三个字段：documentId(String)、action(String，INDEX 或 DELETE)、product(ProductVO，删除时为 null)
     * @throws BizException 400 = 商品 ID 非法；503 = 重查源库失败
     */
    private RepairItemDTO buildRepairItem(String documentId) {
        // 先把 ID 校验一遍再转数字：非法 ID 在这里就 400，不往下走。
        // requireValidProductId 是本类下面的 private 方法。
        long productId = requireValidProductId(documentId);

        // 按主键重查源库。sourceJdbcTemplate 是本类字段，类型 JdbcTemplate，
        //   连的是源库 synchron_demo（@Qualifier("sourceJdbcTemplate")）。
        //   注意字段名和类型不同名：名叫 sourceJdbcTemplate，类型是 JdbcTemplate。
        // query 是 Spring JdbcTemplate 的方法，签名 (String, RowMapper<T>, Object...)，返回 List<T>；
        //   三个参数依次是 SQL、每行的转换器、SQL 里 ? 的实际值。
        // products 空列表 = 源库里已经没有这件商品了。
        List<ProductVO> products;
        try {
            products = sourceJdbcTemplate.query(
                // SELECT_PRODUCT 是本类常量，值为
                //   "SELECT id, name, price, status, updated_at FROM t_product"
                //   结尾没有 ORDER BY，所以能直接拼 WHERE；开头那个空格不能省，
                //   否则拼出 "t_productWHERE"。
                SELECT_PRODUCT + " WHERE id = ?",
                // RowMapper 是 spring-jdbc 的接口，Spring 每返回一行就调一次 mapRow(ResultSet, int)。
                //   用匿名类，不用 lambda。
                new RowMapper<ProductVO>() {
                    // rowNum 是行号（从 0 开始），这里用不到，但签名要求必须有
                    @Override
                    public ProductVO mapRow(ResultSet rs, int rowNum) throws SQLException {
                        // mapMysqlProduct 是本类方法，负责把一行转成归一化后的 ProductVO：
                        //   price 走 toPlainString，updated_at 从 LocalDateTime 转成
                        //   "2026-11-25T22:37:26+08:00" 这种带偏移的字符串。
                        // 复用它的理由：保证这里产出的 updated_at 和 check() 读出来的一字不差，
                        //   否则写进 ES 的 date 字段会解析成别的时刻。
                        return mapMysqlProduct(rs);
                    }
                },
                // 变长参数，按顺序填进 SQL 里的 ?；long 自动装箱成 Long
                productId
            );
        } catch (DataAccessException e) {
            // DataAccessException 是 Spring 统一包装的数据库异常（连不上、SQL 语法错、超时都在里面）
            // 原始异常必须进日志，否则只看到"重查失败"，分不清是密码错、表不存在还是连不上
            log.error("重查商品失败，documentId={}", documentId, e);
            throw new BizException(503, "重查 MySQL 商品失败");
        }

        // item 是要发给管道的指令，先把定位用的 documentId 填上
        RepairItemDTO item = new RepairItemDTO();
        item.setDocumentId(documentId);

        // ── 第 ③ 段：根据查没查到，决定动作 ─────────────────────────────────
        if (products.isEmpty()) {
            // 源库里这件商品没了 → 让管道删 ES 那一条，product 保持 null
            item.setAction("DELETE");
        } else {
            // 源库里还在 → 整份覆盖写回。ES 是整份替换不是局部更新，五个字段必须齐全
            item.setAction("INDEX");
            item.setProduct(products.get(0));
        }

        return item;
    }

    /**
     * 校验修复用的商品 ID，并转成源库主键需要的 long。
     *
     * 两关缺一不可：能解析成数字 + 解析后转回字符串必须和原文一字不差。
     *   第二关专拦 "00101" 和 "+101"：都能解析成 101，但转回来是 "101"，和原文对不上。
     *   放过去的后果是 ES 里同时存在 _id="00101" 和 _id="101" 两条文档，指向同一件商品。
     *
     * @param documentId 来自 sync_diff.document_id，String
     * @return 可以直接当 SQL 参数用的商品主键，long（基本类型）
     * @throws BizException 400 = ID 不符合修复要求
     */
    private long requireValidProductId(String documentId) {

        // ── 两关校验，全过才 return，任何一关不过都抛 400 ─────────────────────
        // productId：解析出来的主键。先声明，try 里赋值，catch 里统一抛 400
        long productId;
        try {
            // 第一关：能解析成数字才算迈过来。null、空串、"abc"、超长数字都会在这里抛 NFE
            productId = Long.parseLong(documentId);
        } catch (NumberFormatException e) {
            // 解析不了：null、空串、"abc"、超长数字。统一 400
            throw new BizException(400, "商品 ID 不符合修复要求");
        }
        // 第二关：必须 > 0；转回字符串必须和原文一字不差（专拦 "007"、"+101" 这类）
        if (productId <= 0 || !Long.toString(productId).equals(documentId)) {
            throw new BizException(400, "商品 ID 不符合修复要求");
        }
        // 两关都过：这个 long 可以直接当 WHERE id = ? 的参数用
        return productId;
    }

}
