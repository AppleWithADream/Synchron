package com.synchron.pipeline.entity;

import lombok.Data;
import com.baomidou.mybatisplus.annotation.*;

/** 固定任务的持久记录；恢复位置仍由 Debezium 文件保存。 */

@Data
@TableName("pipeline_run")
public class PipelineRun {
    // 固定任务 ID；当前只使用 1。
    @TableId(type = IdType.INPUT)
    private Long id;
    // 首次同步是否已经完整完成。
    private Boolean initialized;
    // 最近一次采集失败的原因。
    private String lastError;
}
