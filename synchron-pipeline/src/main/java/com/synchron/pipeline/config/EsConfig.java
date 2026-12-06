package com.synchron.pipeline.config;

import org.springframework.context.annotation.*;

/**
 * 明确构造 ES 7.12 客户端；不会自动建索引或启动同步。
 */
@Configuration
@Profile({"local", "connectivity"})
public class EsConfig {
    /** 创建连接项目 Elasticsearch 的客户端。 */
    @Bean(destroyMethod = "close")
    public org.elasticsearch.client.RestHighLevelClient elasticsearchClient(
            @org.springframework.beans.factory.annotation.Value("${synchron.es.uri}") String uri) {
        return new org.elasticsearch.client.RestHighLevelClient(
                org.elasticsearch.client.RestClient.builder(org.apache.http.HttpHost.create(uri))
                        .setRequestConfigCallback(builder -> builder.setConnectTimeout(2000).setSocketTimeout(5000)));
    }
}
