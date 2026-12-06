package com.synchron.query.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.synchron.common.exception.BizException;
import com.synchron.common.result.Result;
import com.synchron.model.vo.ProductVO;
import com.synchron.model.vo.RouteVO;
import com.synchron.query.client.ScheduleClient;
import com.synchron.query.service.SearchService;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * 查询服务：只读 ES，不写任何数据。
 * 每次查询前必须先向调度服务确认两件事：查哪个索引、首次全量做完没。
 */
@Service
public class SearchServiceImpl implements SearchService {

    /** 调调度服务的 I-02 接口（Feign），拿索引名和"能不能查"。 */
    @Autowired
    private ScheduleClient scheduleClient;

    /**
     * Spring Boot 自动装配的 Jackson 对象。
     * 用它把 ES 返回的 _source JSON 字符串直接转成 ProductVO，
     * 不用手写"从 Map 里挨个取字段再强转"，少一类 ClassCastException。
     */
    @Autowired
    private ObjectMapper objectMapper;

    /**
     * RestHighLevelClient：Elastic 官方提供的 ES Java 客户端类。
     *   它内部维护一个 HTTP 连接池，用来把 get / index / delete / search 这些方法
     *   翻译成对应 ES 的 REST 请求。一个应用只建一个，长期复用。
     *
     * 这个字段的值不由本类 new，而是由 EsConfig 第 13 行的 @Bean 方法造出来，
     * 再按"类型"注入进来（注意：EsConfig 里方法名叫 elasticsearchClient，
     * 这里字段名叫 esClient，名字不同也能注入，因为 @Autowired 是按类型匹配）。
     *
     * EsConfig 类上挂了 @Profile({"local", "connectivity"})：
     *   - 当前配置档是这两个之一 → EsConfig 加载，容器里有这个 Bean，字段被赋值
     *   - 当前配置档是其他值     → EsConfig 整个类不加载，容器里没这个 Bean
     *
     * 所以这里必须写 required = false。如果不写（默认为 true），
     * 在非 local / connectivity 档位启动时，Spring 会因为这个 Bean 找不到而直接启动失败。
     * 代价是：任何用到 esClient 的地方，都必须先自己判 null。
     */
    @Autowired(required = false)
    private RestHighLevelClient esClient;


    /**
     * Q-02：按商品 ID 查一件商品，内容全部来自 ES。
     */
    @Override
    public ProductVO get(String documentId) {
        // 第 1 步：校验商品 ID 的写法。
        // [1-9] 表示第一位只能是 1 到 9，不能是 0；
        // [0-9]* 表示后面可以跟任意多位 0 到 9。
        // 这样 "1"、"101" 能过；"0"、"01"、"+1"、"-5"、"1.0"、"abc"、"" 全部被挡。
        if (documentId == null || !documentId.matches("[1-9][0-9]*")) {
            throw new BizException(400, "商品 ID 必须是规范的正整数");
        }

        // 第 2 步：再兜一次长度。
        // 正则只能保证"是一串数字"，保证不了"这串数字在 Long 范围内"。
        // 20 位以上 parseLong 会抛异常，这里把它转成 400，而不是让 500 冒出去。
        try {
            Long.parseLong(documentId);
        } catch (NumberFormatException e) {
            throw new BizException(400, "商品 ID 超出允许范围");
        }

        // 第 3 步：问调度服务。它会做四道检查（见下面 requireReadableRoute）。
        // route 里不是商品内容，只有 targetIndex 和 readable 两个字段。
        RouteVO route = requireReadableRoute();

        try {
            // 第 4 步：建 GET 请求。ES 按 ID 取文档只要两个参数：
            // 索引名（从调度拿）+ 文档 ID（就是商品主键）。
            // 不需要写查询语句，不需要分页，因为一条文档在索引里位置是唯一的。
            GetRequest request =
                new GetRequest(route.getTargetIndex(), documentId);

            // 第 5 步：真发出去。这一步才真正连 127.0.0.1:9200。
            GetResponse response =
                esClient.get(request, RequestOptions.DEFAULT);

            // 第 6 步：索引在，但这条 ID 没有对应文档。
            // 可能是没同步过，也可能是已经被删了。对调用方来说都是"不存在"，返回 404。
            if (!response.isExists()) {
                throw new BizException(404, "商品不存在");
            }

            // 第 7 步：拿到 _source 的原始 JSON 字符串。
            // 这里用 getSourceAsString() 而不是 getSourceAsMap()，
            // 因为字符串能直接丢给 Jackson，不用管每个字段是什么类型。
            String source = response.getSourceAsString();
            if (source == null || source.isBlank()) {
                throw new BizException(503, "ES 商品内容为空");
            }

            // 第 8 步：JSON 字符串 → ProductVO。
            // ProductVO 的 updatedAt 成员挂了 @JsonProperty("updated_at")，
            // 所以 ES 里的 updated_at 字段会自动落到 updatedAt 上；
            // status 在 ES 里是整数，Jackson 会自动转成 Integer。
            // 这一步没有任何强转，字段名对不上才会报错。
            return objectMapper.readValue(source, ProductVO.class);

        } catch (IOException | ElasticsearchException e) {
            // 三种情况都会走到这里：
            // ① esClient.get() 抛 IOException —— 连不上 ES、读超时
            // ② ElasticsearchException —— ES 返回 5xx 或索引层面的错误
            // ③ objectMapper.readValue() 抛 JsonProcessingException（它是 IOException 的子类）
            //    —— ES 里存的 JSON 坏了或字段类型对不上
            // 三种都不能当成"商品不存在"，所以统一报 503，把真实原因说出来。
            throw new BizException(503, "读取 ES 商品失败，请检查连接、索引和文档内容");
        }
    }

    /**
     * Q-01：按商品名称搜索，返回指定页的商品列表。
     *
     * 和 get() 的区别：get() 是"给一个 id 要一条"，search() 是"给一个词要一页"。
     * 相同的地方：都要先调 requireReadableRoute() 确认能查。
     */
    @Override
    public List<ProductVO> search(String keyword, int page, int size) {
        // 第 1 步：页码和每页条数的范围检查。
        // SearchController 第 24-26 行已经拦过一次，这里再拦一次是防御——
        // 万一以后有别的地方直接调 Service（不经过 Controller），这道检查还在。
        //
        // 注意这两个上限 100 和 ES 的 max_result_window（默认 10000）是有关系的：
        // page=100, size=100 → from = 99*100 = 9900，from+size = 10000，
        // 正好等于 ES 的上限，没有余量。改这两个上限要一起算。
        if (page < 1 || page > 100 || size < 1 || size > 100) {
            throw new BizException(400, "page 为 1~100，size 为 1~100");
        }

        // 第 2 步：五道检查（esClient 非 null、Feign 调调度、code=1、
        // readable 三种取值、targetIndex 非空）全在 requireReadableRoute 里，
        // 这里一行都不用重写。它返回的 route 里就有索引名。
        RouteVO route = requireReadableRoute();

        // 第 3 步：处理关键词。
        // keyword 的签名是 String，@RequestParam(defaultValue = "") 保证不会为 null，
        // 但 Service 层自己再判一次 null 是保险。
        // trim() 去掉首尾空白：传 "  测试  " 和传 "测试" 应该是同一个查询，
        // 传 "   " （全是空格）应该等价于"没传"。
        String actualKeyword = keyword == null ? "" : keyword.trim();

        // 第 4 步：SearchSourceBuilder 是"查询条件的袋子"。
        // 它不是请求本身，只是请求里的 body 部分。
        // 最后会被 request.source(sourceBuilder) 塞进 SearchRequest 里。
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();

        if (actualKeyword.isEmpty()) {
            // 分支一：空关键词 = 查所有商品。
            // matchAllQuery() 生成的条件是 {"match_all": {}}，
            // 意思是"不设任何筛选，索引里所有文档都要"。
            // 注意：match_all 所有文档得分都是 1.0，排序没有稳定依据，
            // 单页查没问题，翻页时可能出现同一条出现在两页里的情况。
            sourceBuilder.query(QueryBuilders.matchAllQuery());
        } else {
            // 分支二：有关键词 = 按 name 字段搜。
            //
            // name 在 ES 的 mapping 里是 text 类型，会被分词器切碎后建索引。
            // matchQuery 做的事：把关键词也切一遍，然后拿切出来的词去匹配，
            // 默认是"任意一个词命中就算命中"（OR 语义）。
            //
            // 举例：搜"测试"，会被切成"测"和"试"两个词，
            //   既会命中"测试商品A"，也会命中只有"测"或只有"试"的商品（比如"测量工具"）。
            //   要"必须包含全部词"得加 .operator(Operator.AND)，本版没加。
            sourceBuilder.query(QueryBuilders.matchQuery("name", actualKeyword));
        }

        // 第 5 步：分页。
        // from 是"跳过多少条"，size 是"取多少条"。
        // 第 2 页、每页 5 条 → 跳过前 5 条，取 5 条。
        //
        // 为什么不能在 Java 里先拿全部再 subList：
        //   ① 商品多了以后要把整个索引拉回来，网络和内存都扛不住
        //   ② from/size 是 ES 端做的，只传当前页的数据回来
        sourceBuilder.from((page - 1) * size);
        sourceBuilder.size(size);

        // 第 6 步：组请求。
        // SearchRequest 的第一个参数是索引名——从调度服务拿的，不是写死的。
        // request.source(sourceBuilder) 把上面那个"条件袋子"塞进去，
        // 这一步之后 request 才是一个完整可发的请求。
        SearchRequest request = new SearchRequest(route.getTargetIndex());
        request.source(sourceBuilder);

        try {
            // 第 7 步：发出去。对应 HTTP 请求是
            // POST /synchron-product/_search，body 是 sourceBuilder 序列化出来的 JSON。
            SearchResponse response =
                esClient.search(request, RequestOptions.DEFAULT);

            // 第 8 步：检查这次搜索本身成不成功。
            //
            // 两个信号必须查：
            // isTimedOut()       → true 表示 ES 在超时时间内没搜完，返回的是部分结果
            // getFailedShards()  → 大于 0 表示有分片查询失败，返回的结果少了那一部分
            //
            // 这两个为真时，getHits() 里仍然会有一批命中，但那是不完整的结果。
            // 如果直接拿去用，前端会看到"少了几个商品"，以为是数据丢了。
            // 所以必须在这儿拦住，报 503，让调用方重试。
            if (response.isTimedOut() || response.getFailedShards() > 0) {
                throw new BizException(503, "ES 搜索未完整成功，请稍后重试");
            }

            List<ProductVO> products = new ArrayList<>();

            // 第 9 步：逐条转。
            // response.getHits() 是一个 Hits 对象，再 .getHits() 才是数组。
            // （为什么两层：外层 Hits 装 total 和 maxScore，内层才是文档列表）
            //
            // 每一批最多 size 条（我们上面设了），所以这个循环最多转 size 次。
            for (SearchHit hit : response.getHits().getHits()) {
                // hit 是"命中结果"，不是文档本身。
                // getSourceAsString() 从 hit 里把 _source 压成 JSON 字符串，
                // 和 get() 里 response.getSourceAsString() 是同一个套路。
                String source = hit.getSourceAsString();
                if (source == null || source.isBlank()) {
                    throw new BizException(503, "ES 商品内容为空");
                }

                // JSON → ProductVO，靠 @JsonProperty("updated_at") 把字段名对上。
                ProductVO product =
                    objectMapper.readValue(source, ProductVO.class);
                products.add(product);
            }

            // 第 10 步：返回。
            // 一条都没搜到也是正常结果，返回空列表，外面的 Result 仍然是 code=1。
            // 不能因为"没搜到"就抛异常——那是"查询成功但结果为空"，
            // 和"服务出问题"是两件事。
            return products;

        } catch (IOException | ElasticsearchException e) {
            // 和 get() 同一套处理：
            //   IOException             → 连不上 ES、读超时
            //   ElasticsearchException   → ES 返回 5xx、索引不存在、from+size 越界
            // 都转成 503，不让底层英文异常冒到接口外面。
            throw new BizException(503, "搜索 ES 商品失败，请检查连接、索引和文档内容");
        }
    }


    /**
     * 两个查询共用：确认 ES 客户端在、调度能调、初始化做完了、索引名不为空。
     * 任何一条不过就抛错，绝不带着不确定的状态去查 ES。
     */
    private RouteVO requireReadableRoute() {
        // 检查一：ES 客户端在不在。不在说明配置档不是 local / connectivity。
        if (esClient == null) {
            throw new BizException(503, "请使用 local 配置连接 Elasticsearch");
        }

        // 检查二：Feign 调 8081 的 I-02。
        // 这条 HTTP 请求由 FeignConfig 自动加上 X-Internal-Token。
        Result<RouteVO> response = scheduleClient.route();

        // 检查三：返回值本身有没有问题。
        // code=1 才是成功；data=null 说明调度那边没拼出 RouteVO。
        if (response == null
            || !Integer.valueOf(1).equals(response.getCode())
            || response.getData() == null) {
            throw new BizException(503, "调度服务未返回有效的查询信息");
        }

        RouteVO route = response.getData();

        // 检查四：readable 三种取值必须分开，不能只判 true/false。
        // null  = 调度那边 pipeline_run 读不到，状态未知 → 503
        // false = 首次全量还没做完，现在 ES 索引是空的，查了也是白查 → 409
        // true  = 可以查
        if (route.getReadable() == null) {
            throw new BizException(503, "无法确认商品初始化状态");
        }
        if (!route.getReadable()) {
            throw new BizException(409, "首次全量尚未完成，请稍后查询");
        }

        // 检查五：索引名不能是空。空索引名丢给 ES 会抛更底层的错，不如早报。
        if (route.getTargetIndex() == null
            || route.getTargetIndex().isBlank()) {
            throw new BizException(503, "商品查询索引未配置");
        }

        return route;
    }
}
