package com.synchron.common.exception;


import lombok.Getter;
/** 可预期的失败。HTTP 状态用来区分参数错误、依赖不可达和功能未实现。 */
@Getter
public class BizException extends RuntimeException {
    private final int status;
    /** 创建默认返回 400 状态码的业务异常。 */
    public BizException(String message) { this(400, message); }
    /** 创建指定状态码和提示信息的业务异常。 */
    public BizException(int status, String message) { super(message); this.status = status; }
}
