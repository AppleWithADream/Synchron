package com.synchron.pipeline.config;

import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * 为一次 MVC 请求绑定 traceId，finally 清理线程上下文。
 */
@Component
@org.springframework.core.annotation.Order(-10)
public class TraceIdFilter extends OncePerRequestFilter {
    /** 读取或生成追踪 ID，并放入当前请求上下文。 */
    @Override
    protected void doFilterInternal(jakarta.servlet.http.HttpServletRequest request,
                                    jakarta.servlet.http.HttpServletResponse response,
                                    jakarta.servlet.FilterChain chain)
            throws jakarta.servlet.ServletException, java.io.IOException {
        String traceId = com.synchron.common.trace.TraceIds.normalize(request.getHeader("X-Request-Id"));
        com.synchron.common.trace.TraceIds.set(traceId);
        org.slf4j.MDC.put("traceId", traceId);
        response.setHeader("X-Request-Id", traceId);
        try {
            chain.doFilter(request, response);
        } finally {
            org.slf4j.MDC.remove("traceId");
            com.synchron.common.trace.TraceIds.clear();
        }
    }
}
