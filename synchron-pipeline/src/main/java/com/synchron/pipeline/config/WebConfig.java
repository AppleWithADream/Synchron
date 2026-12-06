package com.synchron.pipeline.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/** 注册本服务的凭据配置；凭据校验由覆盖全部 handler 的过滤器处理。 */
@Configuration
@EnableConfigurationProperties(SecurityProperties.class)
public class WebConfig {
}
