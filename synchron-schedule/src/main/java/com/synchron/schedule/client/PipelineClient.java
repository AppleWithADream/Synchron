package com.synchron.schedule.client;


import com.synchron.common.result.Result;
import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/** 通过 Nacos 服务名调用，不写死另一个服务的 IP。 */
@FeignClient(name = "synchron-pipeline")
public interface PipelineClient {

    /** 通知管道服务启动商品同步。 */
    @PostMapping("/internal/v1/pipeline/start")
    Result<PipelineVO> start();

    /** 通知管道服务停止商品同步。 */
    @PostMapping("/internal/v1/pipeline/stop")
    Result<PipelineVO> stop();

    /** 向管道服务查询采集运行状态。 */
    @GetMapping("/internal/v1/pipeline/status")
    Result<PipelineVO> status();

    /** 把待修复商品发送给管道服务写入 ES。 */
    @PostMapping("/internal/v1/pipeline/repair")
    Result<RepairVO> repair(@RequestBody List<RepairItemDTO> items);
}
