# Synchron · MySQL 到 Elasticsearch 商品同步

Synchron 用 Debezium 将 `synchron_demo.t_product` 单向同步到 Elasticsearch 的 `synchron-product` 索引。当前固定运行任务 1，提供商品搜索、采集启停、差异检查和按源修复。

**技术栈**　JDK 17、Spring Boot、Spring Cloud Gateway、Nacos、OpenFeign、Debezium Embedded Engine、MySQL、Elasticsearch、Sentinel

[本地演示控制台](demo-web/README.md) · [核心代码入口](docs/核心代码.md)

## 本机联调结果

2026 年 12 月 6 日，在独立的 MySQL 8.0.44 与 Elasticsearch 7.12.1 实例上联调。四个服务使用 `local` 配置。本轮 Feign 使用本机直连，网关通过静态服务发现将控制台请求转给调度和查询服务。

| 用例 | 实际结果 |
| --- | --- |
| 首次全量 | MySQL 的 **12 条商品**全部写入 ES，对照商品 ID、名称和价格，首次初始化标记更新为已完成。 |
| 增量同步 | 验证新增、改价、删除各 **1** 条。商品 `4101` 从 **89.00 元改为 69.00 元**，通过查询接口读到新价格，同时核对了新增和删除对应的 ES 文档。 |
| 停采后对账与修复 | MySQL 和 ES 各有 **12 条**。按主键比对查出缺失、字段不一致和多余文档各 **1** 条。一次修复成功 **3** 条、失败 **0** 条，重新检查后差异为 **0** 条。 |
| 从位点恢复 | 停采期间将商品 `4101` 从 **69.00 元**改到 **63.00 元**，ES 仍保持原价。恢复后状态进入 `RUNNING`，经控制台代理和网关查到 **63.00 元**。 |

各阶段的计数、商品 ID 和修复结果见 [联调回执](docs/sync-repair-verification.json)。

## 核心实现

- **快照与增量。** 同一个 Debezium Engine 从初始快照接续到 Binlog。以 MySQL 主键作为 ES 文档 ID，新增和更新都写到对应 ID，删除按 ID 执行。重放同一条写入事件时，目标仍是同一份文档。[Debezium 配置](synchron-pipeline/src/main/java/com/synchron/pipeline/config/DebeziumConfig.java) · [事件处理](synchron-pipeline/src/main/java/com/synchron/pipeline/engine/ChangeConsumer.java#L231)
- **批次确认与位点恢复。** 批内按顺序写入 ES，I/O 异常时整批最多尝试 3 次。整批写完才调用 `markProcessed` 与 `markBatchFinished`。Debezium 定期将位点刷入 `offsets.dat`，ES 已写入而位点尚未刷盘时退出，恢复后可能重放。表结构历史保存在 `schema-history.dat`，MySQL 的 `pipeline_run` 记录首次全量是否完成及最近错误。[批次确认](synchron-pipeline/src/main/java/com/synchron/pipeline/engine/ChangeConsumer.java#L231) · [恢复检查](synchron-pipeline/src/main/java/com/synchron/pipeline/service/impl/PipelineServiceImpl.java#L107)
- **差异检查与按源修复。** 首次全量完成且采集停止后，按 ID 比对 MySQL 和 ES 两侧数据，识别 ES 缺失、字段不一致和多余文档。每侧读取至多 1,001 条，任一侧超过 1,000 条即拒绝本轮检查。修复接口读取最近一次检查留下的全部待修差异，重新读取 MySQL 当前记录，再按 ID 覆盖或删除 ES 文档。执行后可重新检查，核对还剩哪些差异。[差异检查](synchron-schedule/src/main/java/com/synchron/schedule/service/impl/CheckServiceImpl.java#L110) · [修复编排](synchron-schedule/src/main/java/com/synchron/schedule/service/impl/CheckServiceImpl.java#L827)

## 服务结构

| 服务 | 端口 | 职责 |
| --- | ---: | --- |
| `synchron-gateway` | 8080 | 校验管理令牌，分别将 `/api/v1/**`、`/search/v1/**` 路由到调度和查询服务。 |
| `synchron-schedule` | 8081 | 管理固定任务定义与查询路由，编排启停、检查和修复。 |
| `synchron-pipeline` | 8082 | 运行采集引擎，向 ES 写入，管理采集状态和恢复文件。 |
| `synchron-query` | 8083 | 获取目标索引，提供商品分页搜索和按 ID 查询。 |

Nacos 负责注册发现，网关用 Spring Cloud LoadBalancer 按服务名转发，服务间通过 OpenFeign 调用。外部请求带 `Authorization: Bearer`，内部接口校验 `X-Internal-Token`。列表搜索有独立的 Sentinel 资源 `productSearch`，可在运行时配置限流与熔断规则。[网关路由](synchron-gateway/src/main/resources/application.yml) · [搜索入口](synchron-query/src/main/java/com/synchron/query/controller/SearchController.java#L24)

## 本机演示

1. 打开 [同步控制台](demo-web/README.md)，连接网关，启动任务 1 并确认首次全量完成。
2. 在测试 MySQL 改一条商品价格，再从控制台搜索该商品，对照 ES 中的新价格。
3. 停止采集，在测试索引中把一条商品改成旧价。先检查差异，再执行修复，最后重新检查并对照 MySQL 与 ES 的价格。

也可以在停采期间修改一条源数据，再启动采集，观察状态进入 `RUNNING` 后搜索这件商品，核对停采期间的改动是否同步。

常用网关入口如下。

| 操作 | 接口 |
| --- | --- |
| 查看任务 | `GET /api/v1/tasks/1` |
| 启停任务 | `POST /api/v1/tasks/1/start`、`POST /api/v1/tasks/1/stop` |
| 检查与修复 | `POST /api/v1/tasks/1/check`、`POST /api/v1/tasks/1/repair` |
| 搜索与单条查询 | `GET /search/v1/tasks/1/products`、`GET /search/v1/tasks/1/documents/{documentId}` |

### 联调配置

- 四个服务用 JDK 17 和 `local` 配置运行。准备 Nacos、MySQL 和 ES。源表使用本地 `synchron_demo.t_product`，字段为 `id BIGINT`、`name VARCHAR(100)`、`price DECIMAL(10,2)`、`status INT`、`updated_at DATETIME`，以 `id` 为主键。MySQL 使用 ROW 格式 Binlog，首次快照前至少准备一条商品。新演示环境先创建 `synchron_meta`，再执行 [管理表脚本](db/001-create-simple-meta.sql)，用 [商品 mapping](db/es-product-mapping.json) 准备测试索引。
- 从项目根目录运行 `./tools/prepare-local.ps1` 生成 `.local/credentials.ps1` 和两枚本机令牌，再参照 [.env.example](.env.example) 补齐库账号和密码。Nacos、MySQL 和 ES 的地址默认为本机回环地址。依赖运行在其他主机时，在该文件中设置对应的连接变量。位点和表结构历史默认保存在项目的 `.local/pipeline/task-1`。接续已有演示数据时，仍需指向原恢复目录。

  ```powershell
  $env:SYNCHRON_PIPELINE_STORAGE = Join-Path $PSScriptRoot 'pipeline/task-1'
  ```

- 在根目录运行 `./mvnw.cmd package`，再从四个 PowerShell 窗口分别运行 `./tools/start-service.ps1 -Service schedule`，把服务名依次替换为 `pipeline`、`query`、`gateway`。脚本默认使用 `local` 配置。前端在 `demo-web` 目录用 Node.js 18+ 执行 `node server.mjs`，打开 [本机控制台](http://127.0.0.1:4173/)。

## 当前边界

- 固定单表和单索引。配置来自本地配置文件，Nacos 用于服务发现。直接运行 JAR 时默认加载 `scaffold`，端到端演示使用 `local`，以启用 MySQL、ES 和事务管理器。
- 恢复依赖原位点文件、表结构历史以及仍可读取的 Binlog。恢复轮询时由引擎回调将状态推进到 `RUNNING`。当前首次全量依赖最后一条快照商品记录，因此演示源表应至少准备一条数据。[引擎状态](synchron-pipeline/src/main/java/com/synchron/pipeline/engine/EngineRunner.java)
