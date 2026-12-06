package com.synchron.query.service;


import com.synchron.model.vo.ProductVO;
import java.util.List;

/** 只读查询商品；索引地址通过调度的内部接口获取。 */
public interface SearchService {

    /** 按名称关键词从 ES 查询商品列表。 */
    List<ProductVO> search(String keyword, int page, int size);

    /** 按商品 ID 从 ES 读取一件商品。 */
    ProductVO get(String documentId);
}
