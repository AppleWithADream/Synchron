package com.synchron.pipeline.service;


import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
import java.util.List;
/** 管道入口：所有 ES 写入都从本服务完成。 */
public interface PipelineService {
    /** 启动唯一的商品采集引擎。 */
    PipelineVO start();
    /** 停止商品采集引擎并返回运行状态。 */
    PipelineVO stop();
    /** 读取并返回管道当前的运行状态。 */
    PipelineVO status();
    /** 按修复动作写入或删除 ES 商品。 */
    RepairVO repair(List<RepairItemDTO> items);
}
