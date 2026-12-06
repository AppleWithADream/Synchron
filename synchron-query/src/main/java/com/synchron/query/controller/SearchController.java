package com.synchron.query.controller;


import com.synchron.common.exception.BizException;
import com.synchron.common.result.Result;
import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
import com.synchron.query.service.SearchService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import io.swagger.v3.oas.annotations.Operation;
import com.alibaba.csp.sentinel.annotation.SentinelResource;
import com.alibaba.csp.sentinel.slots.block.BlockException;


/** 商品搜索入口。先查通一条商品，再开发关键词搜索。 */
@RestController
public class SearchController {

    @Autowired
    private SearchService searchService;

    /** 按关键词和分页参数返回商品列表。 */
    @SentinelResource(value = "productSearch", blockHandler = "searchBlocked")
    @GetMapping("/search/v1/tasks/1/products")
    @Operation(summary = "Q-01 按商品名称搜索")
    public Result<java.util.List<ProductVO>> search(
            @RequestParam(name = "keyword", defaultValue = "") String keyword,
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "size", defaultValue = "10") int size) {
        if (page < 1 || page > 100 || size < 1 || size > 100) {
            throw new BizException("page 为 1~100，size 为 1~100");
        }
        return Result.success(searchService.search(keyword, page, size));
    }

    /** 被限流或熔断后走这里。参数和返回值必须和 search 一致，末尾多一个 BlockException。 */
    public Result<java.util.List<ProductVO>> searchBlocked(
        String keyword, int page, int size, BlockException ex) {
        return Result.error("请求太频繁，稍后再试");
    }

    /** 根据商品 ID 返回一件商品。 */
    @GetMapping("/search/v1/tasks/1/documents/{documentId}")
    @Operation(summary = "Q-02 按商品 ID 查询")
    public Result<ProductVO> get(@PathVariable("documentId") String documentId) {
        return Result.success(searchService.get(documentId));
    }
}
