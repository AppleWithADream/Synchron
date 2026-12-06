package com.synchron.schedule.entity;

import lombok.Data;
import com.baomidou.mybatisplus.annotation.*;

/** 最近一次检查发现的差异；0 未修复，1 已修复。 */

@Data
@TableName("sync_diff")
public class SyncDiff {
    // 差异记录的数据库自增 ID。
    @TableId(type = IdType.AUTO)
    private Long id;
    // 所属的固定同步任务 ID。
    private Long taskId;
    // 发生差异的商品 ID。
    private String documentId;
    // 差异类型，例如缺失、内容不同或多余。
    private String diffType;
    // 差异的简要说明。
    private String detail;
    // 是否已修复：0 未修复，1 已修复。
    private Integer repaired;
}
