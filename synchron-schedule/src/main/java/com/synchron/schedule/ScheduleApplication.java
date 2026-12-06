package com.synchron.schedule;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.EnableDiscoveryClient;
import org.springframework.cloud.openfeign.EnableFeignClients;

/**
 * schedule 服务启动入口，不自动启动任何采集任务。
 */
@SpringBootApplication
@EnableDiscoveryClient
@EnableFeignClients(basePackages = "com.synchron.schedule.client")
public class ScheduleApplication {
    /** 启动调度服务。 */
    public static void main(String[] args) {
        SpringApplication.run(ScheduleApplication.class, args);
    }
}
