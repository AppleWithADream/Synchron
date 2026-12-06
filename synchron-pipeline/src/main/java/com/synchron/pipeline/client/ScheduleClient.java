package com.synchron.pipeline.client;


import com.synchron.common.result.Result;
import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.*;
/** 通过 Nacos 服务名调用，不写死另一个服务的 IP。 */
@FeignClient(name = "synchron-schedule")
public interface ScheduleClient {

    /** 向调度服务取得固定商品任务的定义。 */
    @GetMapping("/internal/v1/tasks/1/definition")
    Result<TaskDTO> definition();
}
