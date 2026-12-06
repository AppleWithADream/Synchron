package com.synchron.model.dto;

import lombok.Data;
import com.synchron.model.vo.ProductVO;

/** 修复动作：调度重新读取源库后，由管道统一写 ES。
 * 要发给管道的指令 */

@Data
public class RepairItemDTO {
    // 商品主键。
    private String documentId;
    // INDEX 表示覆盖写，DELETE 表示删除。
    private String action;
    // 覆盖写时的最新商品；删除时为空。
    private ProductVO product;
}
