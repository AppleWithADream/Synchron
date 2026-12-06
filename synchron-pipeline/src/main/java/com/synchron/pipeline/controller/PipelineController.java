package com.synchron.pipeline.controller;


import com.synchron.common.result.Result;
import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
import com.synchron.pipeline.service.PipelineService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import io.swagger.v3.oas.annotations.Operation;
/** 接收调度的内部调用。管道负责所有 ES 写入，Gateway 不公开这些路径。 */
@RestController
public class PipelineController {
    @Autowired
    private PipelineService pipelineService;

    /** 接收启动请求并交给管道启动商品同步。 */
    @PostMapping("/internal/v1/pipeline/start")
    @Operation(summary = "P-01 启动唯一的采集引擎")
    public Result<PipelineVO> start() {
        return Result.success(pipelineService.start());
    }

    /** 接收停止请求并交给管道停止商品同步。 */
    @PostMapping("/internal/v1/pipeline/stop")
    @Operation(summary = "P-02 停止引擎并等待退出")
    public Result<PipelineVO> stop() {
        return Result.success(pipelineService.stop());
    }

    /** 返回管道当前的运行状态。 */
    @GetMapping("/internal/v1/pipeline/status")
    @Operation(summary = "P-03 查看实际运行状态")
    public Result<PipelineVO> status() {
        return Result.success(pipelineService.status());
    }

    /** 接收修复请求并返回成功与失败数量。 */
    @PostMapping("/internal/v1/pipeline/repair")
    @Operation(summary = "P-04 执行修复写入")
    public Result<RepairVO> repair(@RequestBody java.util.List<RepairItemDTO> items) {
        return Result.success(pipelineService.repair(items));
    }
}
