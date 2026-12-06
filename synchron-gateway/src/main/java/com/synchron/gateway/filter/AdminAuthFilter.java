package com.synchron.gateway.filter;

import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;
import com.synchron.gateway.config.SecurityProperties;

/**
 * 入口认证、内部头清理、trace 透传；不在 Netty 线程使用 ThreadLocal。
 */
@Component
public class AdminAuthFilter implements org.springframework.web.server.WebFilter, org.springframework.core.Ordered {
    @Autowired
    private SecurityProperties security;
    @Autowired
    private com.fasterxml.jackson.databind.ObjectMapper objectMapper;

    /** 让网关认证过滤器先于普通路由过滤器执行。 */
    @Override
    public int getOrder() { return -100; }

    /** 检查网关请求的管理令牌，并移除外部传入的内部令牌。 */
    @Override
    public reactor.core.publisher.Mono<Void> filter(org.springframework.web.server.ServerWebExchange exchange,
                                                    org.springframework.web.server.WebFilterChain chain) {
        String traceId = com.synchron.common.trace.TraceIds.normalize(
                exchange.getRequest().getHeaders().getFirst("X-Request-Id"));
        exchange.getResponse().getHeaders().set("X-Request-Id", traceId);
        String header = exchange.getRequest().getHeaders().getFirst("Authorization");
        String supplied = header != null && header.startsWith("Bearer ") ? header.substring(7) : "";
        if (!java.security.MessageDigest.isEqual(security.getAdminToken().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                supplied.getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
            exchange.getResponse().setStatusCode(org.springframework.http.HttpStatus.UNAUTHORIZED);
            exchange.getResponse().getHeaders().setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            byte[] body;
            try {
                body = objectMapper.writeValueAsBytes(com.synchron.common.result.Result.error("请求凭据无效"));
            } catch (com.fasterxml.jackson.core.JsonProcessingException exception) {
                return reactor.core.publisher.Mono.error(exception);
            }
            return exchange.getResponse().writeWith(reactor.core.publisher.Mono.just(
                    exchange.getResponse().bufferFactory().wrap(body)));
        }
        var request = exchange.getRequest().mutate().headers(headers -> {
            headers.remove("X-Internal-Token");
            headers.set("X-Request-Id", traceId);
        }).build();
        return chain.filter(exchange.mutate().request(request).build());
    }
}
