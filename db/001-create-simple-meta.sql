-- 2026-11-14 已在本机执行，当前环境不要重复执行。其它环境使用前按 README 核对旧表。
USE synchron_meta;
CREATE TABLE pipeline_run (
  id BIGINT NOT NULL COMMENT '固定任务 ID，首版为 1',
  initialized BOOLEAN NOT NULL DEFAULT FALSE COMMENT '首次全量及 ES 写入是否已完成',
  last_error VARCHAR(1000) NULL COMMENT '最近失败原因，不包含凭据',
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='固定管道的必要持久信息，不能代替完整恢复文件';
INSERT INTO pipeline_run (id, initialized) VALUES (1, FALSE);

CREATE TABLE sync_diff (
  id BIGINT NOT NULL AUTO_INCREMENT COMMENT '差异记录 ID',
  task_id BIGINT NOT NULL COMMENT '固定任务 ID，首版为 1',
  document_id VARCHAR(20) NOT NULL COMMENT '商品主键',
  diff_type VARCHAR(32) NOT NULL COMMENT 'MISSING_IN_ES / VALUE_MISMATCH / EXTRA_IN_ES',
  detail VARCHAR(1000) NULL COMMENT '字段差异说明',
  repaired INT NOT NULL DEFAULT 0 COMMENT '0 未修复，1 实际修复成功',
  PRIMARY KEY (id),
  KEY idx_task (task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='最近一次完整检查的差异';
