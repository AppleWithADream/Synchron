package com.synchron.schedule.config;

import lombok.*;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * 两类凭据从环境变量注入，不能写入日志。
 */
@Data
@Validated
@ConfigurationProperties(prefix = "synchron.security")
public class SecurityProperties {
    @NotBlank(message = "请配置 SYNCHRON_ADMIN_TOKEN")
    @ToString.Exclude
    private String adminToken;

    @NotBlank(message = "请配置 SYNCHRON_INTERNAL_TOKEN")
    @ToString.Exclude
    private String internalToken;
}
