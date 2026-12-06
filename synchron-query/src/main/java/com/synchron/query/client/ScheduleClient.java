package com.synchron.query.client;

import com.synchron.common.result.Result;
import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.*;

/** 通过 Nacos 服务名调用，不写死另一个服务的 IP。 */
@FeignClient(name = "synchron-schedule")
public interface ScheduleClient {

    /** 向调度服务查询商品索引和可读状态。 */
    @GetMapping("/internal/v1/tasks/1/route")
    Result<RouteVO> route();
}
