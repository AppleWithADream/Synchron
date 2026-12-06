package com.synchron.model.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

/** 商品返回对象。JDBC 和 Debezium 都应转换为这套相同的业务字段。 */

@Data
public class ProductVO {
    // 商品 ID，对应 t_product.id；用字符串避免前端整数精度问题。
    private String id;
    // 商品名称，对应 t_product.name。
    private String name;
    // 商品价格，对应 t_product.price；保留两位小数。
    private String price;
    // 商品状态，对应 t_product.status。
    private Integer status;
    // 商品更新时间，对应 t_product.updated_at。
    @JsonProperty("updated_at")
    private String updatedAt;
}
