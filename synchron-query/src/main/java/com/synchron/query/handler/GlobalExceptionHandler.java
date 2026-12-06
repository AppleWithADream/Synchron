package com.synchron.query.handler;


import com.synchron.common.result.Result;
import com.synchron.common.exception.BizException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import lombok.extern.slf4j.Slf4j;

/** 把异常转换成统一返回值，保留 HTTP 错误状态，避免失败看起来像成功。 */

@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    /** 把主动抛出的业务异常转换成对应状态码和错误响应。 */
    @ExceptionHandler(BizException.class)
    public ResponseEntity<Result<Void>> business(BizException e) {
        return ResponseEntity.status(e.getStatus()).body(Result.error(e.getMessage()));
    }

    /** 把远程服务调用失败转换成接口错误响应。 */
    @ExceptionHandler(feign.FeignException.class)
    public ResponseEntity<Result<Void>> remote(feign.FeignException e) {
        int status = e.status() == 501 ? 501 : 503;
        return ResponseEntity.status(status).body(Result.error(
                status == 501 ? "远端功能尚未实现" : "依赖服务暂不可达"));
    }

    /** 把未预期异常转换成接口错误响应。 */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Result<Void>> unexpected(Exception e) {
        if (e instanceof org.springframework.web.ErrorResponse error && error.getStatusCode().is4xxClientError()) {
            return ResponseEntity.status(error.getStatusCode()).body(Result.error("请求路径、方法或参数不正确"));
        }
        log.error("服务处理失败，请查看当前异常", e);
        return ResponseEntity.status(500).body(Result.error("服务处理失败，请查看控制台日志"));
    }
}
