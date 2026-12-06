package com.synchron.pipeline.handler;


import com.synchron.common.result.Result;
import com.synchron.common.exception.BizException;
import org.springframework.http.ResponseEntity;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import feign.FeignException;
import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.web.ErrorResponse;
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
     * 现在把 409 单独拎出来：
     *   409 = 下游明确说「你现在这个状态不能做这件事」，这是它的业务判断，原因在响应体里。
     *         既然它已经说清楚了，我们就不该翻译，直接把状态码和原因原样往上报。
     *   501 = 下游说「这个功能还没实现」。
     *   其他 = 还是 503「依赖服务暂不可达」，包括真连不上、超时、下游内部报错。
     */
    @ExceptionHandler(FeignException.class)
    public ResponseEntity<Result<Void>> remote(FeignException e) {
        // 409 单独处理：原样透传，不动它的意思
        if (e.status() == 409) {
            // 先给一句兜底，万一解析不出原因也不至于空白
            String message = "下游服务当前无法执行此操作，请查看下游日志";

            try {
                // 下游返回的格式是 {"code":0,"msg":"具体原因","data":null}
                // path() 比 get() 安全：字段不存在时返回一个空节点，不会抛空指针
                JsonNode body = objectMapper.readTree(e.contentUTF8());
                if (body != null && body.path("code").asInt(-1) == 0) {
                    String reason = body.path("msg").textValue();
                    if (reason != null && !reason.isBlank()) {
                        message = reason;
                    }
                }
            } catch (JsonProcessingException ignored) {
                // 响应体不是合法 JSON（比如下游直接吐了一段 HTML 错误页），就用上面那句兜底
            }

            return ResponseEntity.status(409).body(Result.error(message));
        }

        // 其余情况维持原来的规则
        int status = e.status() == 501 ? 501 : 503;
        return ResponseEntity.status(status).body(Result.error(
            status == 501 ? "远端功能尚未实现" : "依赖服务暂不可达"));
    }


    /**
     * 处理我们主动抛出的业务异常（BizException）。
     *
     * 这类异常的特点是：抛的时候就已经想好了「该回什么码、该说什么话」。
     * 比如 throw new BizException(409, "商品索引不存在，请先创建索引")
     * 那个 409 和那句文案都是我们自己写的，不需要再加工，原样交出去就行。
     *
     * 它是三个处理方法里最具体的一个，Spring 按「越具体越优先」的顺序挑，先挑它。
     */
    @ExceptionHandler(BizException.class)
    public ResponseEntity<Result<Void>> business(BizException e) {
        // e.getStatus()  → 抛的时候写的那个状态码（单参数构造没写状态码的话，默认是 400）
        // e.getMessage() → 抛的时候写的那句文案
        // Result.error() → 统一格式 {"code":0,"msg":"...","data":null}
        return ResponseEntity.status(e.getStatus()).body(Result.error(e.getMessage()));
    }


    /**
     * 兜底：凡是没被上面两个方法认领的异常，最后都掉到这儿。
     *
     * 里面要分两种情况，因为「请求本身写错了」和「服务真的出问题了」不该回同一个数：
     *
     * ① 请求写错了 —— 路径不存在、请求方法不对（拿 GET 去打 POST 接口）、
     *    参数类型转不过去（path 里该给数字却给了字母）。
     *    这类异常是 Spring 自己抛的，它实现的 ErrorResponse 接口里自带正确的 4xx 状态码。
     *    直接用它给的那个码，文案统一说「请求写错了」。
     *
     *    不单独判这一下的话，用户明明只是 URL 少打一个字母，会看到 500「服务处理失败」，
     *    以为后端挂了，白排查半天。
     *
     * ② 真没料到的问题 —— 空指针、数据库连接池耗尽之类。
     *    这种必须把完整堆栈打进日志（log.error 第二个参数传 e 就是为了打堆栈），
     *    但返回给用户的只能是一句笼统的话，不能把堆栈吐到前端。
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Result<Void>> unexpected(Exception e) {
        // instanceof 后面直接跟变量名 error，是 Java 16 之后的写法：
        // 判断成立的同时就把 e 转成 ErrorResponse 存进 error，省掉一次强制转换
        if (e instanceof ErrorResponse error && error.getStatusCode().is4xxClientError()) {
            // 4xx 说明是调用方写错了，用它自己的状态码，文案统一
            return ResponseEntity.status(error.getStatusCode())
                .body(Result.error("请求路径、方法或参数不正确"));
        }
        // 走到这里说明不是「请求写错」，是服务内部真出问题。先留完整日志，再回 500
        log.error("服务处理失败，请查看当前异常", e);
        return ResponseEntity.status(500).body(Result.error("服务处理失败，请查看控制台日志"));
    }


}
