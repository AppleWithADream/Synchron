package com.synchron.schedule.service;


import com.synchron.model.vo.RepairVO;
import com.synchron.schedule.entity.SyncDiff;
import java.util.List;
/** 检查和修复固定商品表；演示时先停止采集，暂停手动修改商品。 */
public interface CheckService {
    /** 比较 MySQL 与 ES 的商品，生成差异记录。 */
    List<SyncDiff> check();
    /** 按当前 MySQL 数据修复已发现的商品差异。 */
    RepairVO repair();
}
