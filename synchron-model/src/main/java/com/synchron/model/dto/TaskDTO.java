package com.synchron.model.dto;

import lombok.Data;

import java.util.List;

/** 固定任务定义：只同步商品表，内部接口不返回账号或密码。 */

@Data
public class TaskDTO {
    // 固定任务 ID 为 1。
    private Long taskId;
    // 业务库：synchron_demo。
    private String database;
    // 业务表：t_product。
    private String tableName;
    // 商品主键：id。
    private String primaryKey;
    // 固定的五个商品字段。
    private List<String> fields;
    // ES 索引：synchron-product。
    private String targetIndex;
    // 商品时间按 Asia/Shanghai 解释。
    private String sourceTimeZone;
}
