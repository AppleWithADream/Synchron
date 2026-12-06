package com.synchron.model.vo;

import lombok.Data;

/** 修复汇总：只有实际成功的差异才标记已修复。 */

@Data
public class RepairVO {
    // 修复成功条数。
    private Integer succeeded;
    // 修复失败条数。
    private Integer failed;
}
