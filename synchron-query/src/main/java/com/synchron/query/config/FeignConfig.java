package com.synchron.query.config;


import org.springframework.context.annotation.*;
import org.springframework.beans.factory.annotation.Autowired;

/** Feign 自动附加内部令牌；超时后不要偷偷重复发送启停命令。 */

@Configuration
public class FeignConfig {

    @Autowired
    private SecurityProperties security;

    /** 为 Feign 服务间请求自动添加内部令牌。 */
    @Bean
    public feign.RequestInterceptor internalToken() {
        return template -> template.header("X-Internal-Token", security.getInternalToken());
    }

    /** 关闭 Feign 自动重试，避免重复执行写操作。 */
    @Bean
    public feign.Retryer retryer() {
        return feign.Retryer.NEVER_RETRY;
    }

    /** 设置 Feign 连接和响应的等待时间。 */
    @Bean
    public feign.Request.Options requestOptions() {
        return new feign.Request.Options(2, java.util.concurrent.TimeUnit.SECONDS,
                5, java.util.concurrent.TimeUnit.SECONDS, false);
    }
}
