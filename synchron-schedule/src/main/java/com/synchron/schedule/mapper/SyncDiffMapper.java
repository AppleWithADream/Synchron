package com.synchron.schedule.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.synchron.schedule.entity.SyncDiff;

/** 只操作本服务负责的管理表，local 模式才扫描。 */

public interface SyncDiffMapper extends BaseMapper<SyncDiff> { }
