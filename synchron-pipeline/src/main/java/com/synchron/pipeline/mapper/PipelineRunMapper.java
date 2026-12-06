package com.synchron.pipeline.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.synchron.pipeline.entity.PipelineRun;

/** 只操作本服务负责的管理表，local 模式才扫描。 */
public interface PipelineRunMapper extends BaseMapper<PipelineRun> { }
