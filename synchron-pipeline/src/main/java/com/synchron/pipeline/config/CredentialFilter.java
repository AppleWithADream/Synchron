package com.synchron.pipeline.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.synchron.common.result.Result;
import com.synchron.common.trace.TraceIds;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/** 公开、内部与健康接口分别校验凭据；不记录请求中的令牌。 */
@Component
@Order(0)
public class CredentialFilter extends OncePerRequestFilter {
    @Autowired
    private SecurityProperties security;
    @Autowired
    private ObjectMapper objectMapper;

    /** 判断当前请求是否需要执行令牌校验。 */
    @Override
    protected boolean shouldNotFilter(jakarta.servlet.http.HttpServletRequest request) {
        String path = request.getRequestURI();
        return !(path.startsWith("/api/") || path.startsWith("/search/")
                || path.startsWith("/internal/") || path.startsWith("/actuator/"));
    }

    /** 根据请求路径校验管理令牌或内部令牌。 */
    @Override
    protected void doFilterInternal(jakarta.servlet.http.HttpServletRequest request,
                                    jakarta.servlet.http.HttpServletResponse response,
                                    jakarta.servlet.FilterChain chain)
            throws jakarta.servlet.ServletException, java.io.IOException {
        boolean internal = request.getRequestURI().startsWith("/internal/");
        String supplied = internal ? request.getHeader("X-Internal-Token") : request.getHeader("Authorization");
        if (!internal) {
            supplied = supplied != null && supplied.startsWith("Bearer ") ? supplied.substring(7) : null;
        }
        String expected = internal ? security.getInternalToken() : security.getAdminToken();
        if (supplied == null || !java.security.MessageDigest.isEqual(
                expected.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                supplied.getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
            response.setStatus(401);
            response.setContentType("application/json");
            response.setCharacterEncoding("UTF-8");
            objectMapper.writeValue(response.getWriter(), Result.error("请求凭据无效"));
            return;
        }
        chain.doFilter(request, response);
    }
}
