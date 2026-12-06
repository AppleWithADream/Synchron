package com.synchron.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.EnableDiscoveryClient;

/**
 * gateway 服务启动入口，不自动启动任何采集任务。
 */
@SpringBootApplication
@EnableDiscoveryClient
public class GatewayApplication {
    /** 启动网关服务。 */
    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }
}
