package com.synchron.common.result;


import lombok.Data;
import java.io.Serializable;
/** 接口统一返回封装，code=1成功，code=0失败，data承载业务数据 */
@Data
public class Result<T> implements Serializable {
    // 响应码
    private Integer code;
    // 提示信息
    private String msg;
    // 返回数据
    private T data;

    /** 成功，携带数据 */
    public static <T> Result<T> success(T data) {
        Result<T> result = new Result<>();
        result.setCode(1);
        result.setData(data);
        return result;
    }

    /** 成功，无返回数据 */
    public static <T> Result<T> success() {
        return success(null);
    }

    /** 失败，传入提示信息 */
    public static <T> Result<T> error(String message) {
        Result<T> result = new Result<>();
        result.setCode(0);
        result.setMsg(message);
        return result;
    }
}
