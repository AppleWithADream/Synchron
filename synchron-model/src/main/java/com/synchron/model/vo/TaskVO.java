package com.synchron.model.vo;

import lombok.Data;
import com.synchron.model.dto.TaskDTO;
/** 任务页面的数据：固定定义加管道实际状态。 */
@Data
public class TaskVO {
    // 固定任务定义。
    private TaskDTO definition;
    // 管道报告的实际状态。
    private PipelineVO runtime;
}
