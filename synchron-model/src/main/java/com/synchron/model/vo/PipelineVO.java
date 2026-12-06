package com.synchron.model.vo;

import lombok.Data;

/** 管道实际运行情况；应用重启后先停止，尚未读取数据库时 initialized 为 null。 */

@Data
public class PipelineVO {
    // STOPPED / INITIALIZING / RUNNING / ERROR。
    private String status;
    // 首次全量是否完成；null 表示尚未读取持久记录。
    private Boolean initialized;
    // 最近成功处理的日志文件，仅用于观察。
    private String binlogFile;
    // 最近成功处理的位置，仅用于观察。
    private Long binlogPos;
    // 最近错误，不能包含密码。
    private String lastError;
}
