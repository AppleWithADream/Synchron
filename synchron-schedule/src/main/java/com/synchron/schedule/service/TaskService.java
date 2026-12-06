package com.synchron.schedule.service;


import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
/** 固定任务管理；实际是否运行，要询问管道服务。 */
public interface TaskService {
    /** 返回任务 1 要同步的表、字段和 ES 索引。 */
    TaskDTO definition();

    /** 组合固定任务定义和管道运行状态。 */
    TaskVO get();

    /** 通知管道启动商品同步并返回运行状态。 */
    PipelineVO start();

    /** 通知管道停止商品同步并返回运行状态。 */
    PipelineVO stop();

    /** 返回商品索引名称，以及管道是否完成初始化。 */
    RouteVO route();
}
