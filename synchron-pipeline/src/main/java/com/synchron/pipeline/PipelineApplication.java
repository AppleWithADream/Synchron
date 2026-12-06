package com.synchron.pipeline;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.EnableDiscoveryClient;
import org.springframework.cloud.openfeign.EnableFeignClients;

/**
 * pipeline 服务启动入口，不自动启动任何采集任务。
 */
@SpringBootApplication
@EnableDiscoveryClient
@EnableFeignClients(basePackages = "com.synchron.pipeline.client")
public class PipelineApplication {
    /** 启动管道服务。 */
    public static void main(String[] args) {
        SpringApplication.run(PipelineApplication.class, args);
    }
}
