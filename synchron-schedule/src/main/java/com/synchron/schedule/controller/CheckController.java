package com.synchron.schedule.controller;


import com.synchron.common.result.Result;
import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
import com.synchron.schedule.service.CheckService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import io.swagger.v3.oas.annotations.Operation;
/** 检查和修复的入口。先停止采集，再检查、修复、重新检查。 */
@RestController
public class CheckController {
    @Autowired
    private CheckService checkService;

    /** 接收一致性检查请求并返回差异记录。 */
    @PostMapping("/api/v1/tasks/1/check")
    @Operation(summary = "S-04 检查商品差异")
    public Result<java.util.List<com.synchron.schedule.entity.SyncDiff>> check() {
        return Result.success(checkService.check());
    }
    /** 接收修复请求并返回成功与失败数量。 */
    @PostMapping("/api/v1/tasks/1/repair")
    @Operation(summary = "S-05 修复最近一次检查的差异")
    public Result<RepairVO> repair() { return Result.success(checkService.repair()); }
}
