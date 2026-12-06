package com.synchron.query;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.EnableDiscoveryClient;
import org.springframework.cloud.openfeign.EnableFeignClients;

/**
 * query 服务启动入口，不自动启动任何采集任务。
 */
@SpringBootApplication
@EnableDiscoveryClient
@EnableFeignClients(basePackages = "com.synchron.query.client")
public class QueryApplication {
    /** 启动查询服务。 */
    public static void main(String[] args) {
        SpringApplication.run(QueryApplication.class, args);
    }
}
