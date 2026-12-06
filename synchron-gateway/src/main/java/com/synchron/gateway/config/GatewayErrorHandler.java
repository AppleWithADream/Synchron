package com.synchron.gateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.synchron.common.result.Result;
import com.synchron.common.trace.TraceIds;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.web.reactive.error.ErrorWebExceptionHandler;
import org.springframework.core.annotation.Order;
import org.springframework.http.*;
import org.springframework.stereotype.Component;
import org.springframework.web.server.*;
import reactor.core.publisher.Mono;

/** 响应式异常适配，不能把 MVC Advice 放到网关。 */
@Component
@Order(-2)
public class GatewayErrorHandler implements ErrorWebExceptionHandler {
    @Autowired
    private ObjectMapper objectMapper;

    /** 把网关处理时的异常写成统一错误响应。 */
    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable error) {
        if (exchange.getResponse().isCommitted()) {
            return Mono.error(error);
        }
        int status = error instanceof ResponseStatusException exception
                ? exception.getStatusCode().value() : 500;
        String code = status == 404 ? "RESOURCE_NOT_FOUND"
                : status >= 500 ? "DEPENDENCY_UNAVAILABLE" : "INVALID_REQUEST";
        String traceId = TraceIds.normalize(exchange.getResponse().getHeaders().getFirst("X-Request-Id"));
        exchange.getResponse().setStatusCode(HttpStatusCode.valueOf(status));
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        exchange.getResponse().getHeaders().set("X-Request-Id", traceId);
        try {
            byte[] data = objectMapper.writeValueAsBytes(Result.error("网关请求未完成，请按 X-Request-Id 排查"));
            return exchange.getResponse().writeWith(Mono.just(exchange.getResponse().bufferFactory().wrap(data)));
        } catch (com.fasterxml.jackson.core.JsonProcessingException exception) {
            return Mono.error(exception);
        }
    }
}
