package com.synchron.model.vo;

import lombok.Data;
/** 查询服务需要的索引入口和初始化情况。 */
@Data
public class RouteVO {
    // 固定 ES 索引名。
    private String targetIndex;
    // 首次全量完成后为 true；未知时为 null。
    private Boolean readable;
}
