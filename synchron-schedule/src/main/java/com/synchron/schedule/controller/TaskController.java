package com.synchron.schedule.controller;


import com.synchron.common.result.Result;
import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
import com.synchron.schedule.service.TaskService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import io.swagger.v3.oas.annotations.Operation;
/** 固定商品任务的入口。Controller 接收请求，业务操作交给 Service。 */
@RestController
public class TaskController {
    @Autowired
    private TaskService taskService;

    /** 返回固定任务定义和管道运行状态。 */
    @GetMapping("/api/v1/tasks/1")
    @Operation(summary = "S-01 查看固定任务与实际运行状态")
    public Result<TaskVO> get() {
        return Result.success(taskService.get());
    }

    /** 接收启动请求并交给管道启动商品同步。 */
    @PostMapping("/api/v1/tasks/1/start")
    @Operation(summary = "S-02 启动商品同步")
    public Result<PipelineVO> start() {
        return Result.success(taskService.start());
    }

    /** 接收停止请求并交给管道停止商品同步。 */
    @PostMapping("/api/v1/tasks/1/stop")
    @Operation(summary = "S-03 停止商品同步")
    public Result<PipelineVO> stop() {
        return Result.success(taskService.stop());
    }

    /** 把固定商品任务定义返回给管道服务。 */
    @GetMapping("/internal/v1/tasks/1/definition")
    @Operation(summary = "I-01 管道读取固定定义")
    public Result<TaskDTO> definition() {
        return Result.success(taskService.definition());
    }

    /** 把商品索引和可读状态返回给查询服务。 */
    @GetMapping("/internal/v1/tasks/1/route")
    @Operation(summary = "I-02 查询服务读取索引与初始化情况")
    public Result<RouteVO> route() {
        return Result.success(taskService.route());
    }
}
