package com.synchron.pipeline.config;

import org.springframework.context.annotation.*;

/**
 * 接口说明使用 OpenAPI 3；不把文档注解混入业务算法。
 */
@Configuration
public class OpenApiConfig {
    /** 配置 Swagger 中的接口名称和认证方式。 */
    @Bean
    public io.swagger.v3.oas.models.OpenAPI synchronApi() {
        return new io.swagger.v3.oas.models.OpenAPI()
                .info(new io.swagger.v3.oas.models.info.Info().title("Synchron 接口").version("0.1.0"))
                .addSecurityItem(new io.swagger.v3.oas.models.security.SecurityRequirement().addList("adminToken"))
                .components(new io.swagger.v3.oas.models.Components().addSecuritySchemes("adminToken",
                        new io.swagger.v3.oas.models.security.SecurityScheme()
                                .type(io.swagger.v3.oas.models.security.SecurityScheme.Type.HTTP)
                                .scheme("bearer")));
    }
}
