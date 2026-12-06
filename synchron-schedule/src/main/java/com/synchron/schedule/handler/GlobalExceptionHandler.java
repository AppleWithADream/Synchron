package com.synchron.schedule.handler;


import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.synchron.common.result.Result;
import com.synchron.common.exception.BizException;
import feign.FeignException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import lombok.extern.slf4j.Slf4j;

/** 把异常转换成统一返回值，保留 HTTP 错误状态，避免失败看起来像成功。 */

@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    /** 用来把下游返回的那段错误 JSON 解析开，从里面取出真正的原因。 */
    @Autowired
    private ObjectMapper objectMapper;

    /**
     * 处理「调下游失败」这一种情况。
     *
     * 以前的写法是：只要状态码不是 501，一律变成 503 + 「依赖服务暂不可达」。
     * 结果下游明明说了「恢复文件不完整」或者「商品索引不存在」，
     * 到这一层就被换成了一句什么都说明不了的话，用户不知道该查什么。
     *
     * 所以现在按状态码分成三种情况处理。三种分别是什么？
     * 下游已经在响应体里写清楚原因的那一种，这一层还要不要再翻译一遍？
     *
     * @param e Feign 抛出的异常，类型 feign.FeignException；
     *          里面有两个方法：status()（Integer，HTTP 状态码）、contentUTF8()（String，响应体原文）
     */
    @ExceptionHandler(FeignException.class)
    public ResponseEntity<Result<Void>> remote(FeignException e) {
        if (e.status() == 409) {

            // 兜底文案必须先有值：解析失败也不会留下空白
            String message = "管道服务当前无法执行此操作，请查看管道日志";

            try {
                // contentUTF8 取下游响应体原文，readTree 把它解析成 JsonNode
                JsonNode body = objectMapper.readTree(e.contentUTF8());

                // code == 0 是下游自己约定的"我给了原因"；path 取不存在的字段不会抛空指针
                if (body != null && body.path("code").asInt(-1) == 0) {
                    // msg 里才是真正的原因原文
                    String reason = body.path("msg").textValue();
                    // 空字符串也当没给，继续用兜底那句
                    if (reason != null && !reason.isBlank()) {
                        message = reason;
                    }
                }
            } catch (JsonProcessingException ignored) {
                // 响应体不是合法 JSON（比如下游直接吐了 HTML 错误页），兜底文案生效
            }

            // 409 原样透传，报的原因就是下游那句
            return ResponseEntity.status(409).body(Result.error(message));
        }

        // 501 保留原意，其它一律 503：连不上、超时、下游 5xx 都属于"对方不可用"
        int status = e.status() == 501 ? 501 : 503;
        // 必须用 ResponseEntity：直接返回 Result 会被 Spring 包成 HTTP 200，失败看起来像成功
        return ResponseEntity.status(status).body(Result.error(
            status == 501 ? "远端功能尚未实现" : "依赖服务暂不可达"));
    }


    /** 把主动抛出的业务异常转换成对应状态码和错误响应。 */
    @ExceptionHandler(BizException.class)
    public ResponseEntity<Result<Void>> business(BizException e) {
        return ResponseEntity.status(e.getStatus()).body(Result.error(e.getMessage()));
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
