package com.synchron.schedule.service.impl;


import com.synchron.common.exception.BizException;
import com.synchron.common.result.Result;
import com.synchron.model.dto.*;
import com.synchron.model.vo.*;
import com.synchron.schedule.client.PipelineClient;
import com.synchron.schedule.config.TaskProperties;
import com.synchron.schedule.service.TaskService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
/**
 * 调度固定商品任务。
 * 调度只发命令和汇总状态；是否启动成功由管道回答，不能自己假装已经运行。
 */
@Service
public class TaskServiceImpl implements TaskService {
    @Autowired
    private TaskProperties taskProperties;
    @Autowired
    private PipelineClient pipelineClient;

    /** 返回固定的商品定义，不包含数据库凭据。 */
    @Override
    public TaskDTO definition() {
        TaskDTO task = new TaskDTO();
        task.setTaskId(1L);
        task.setDatabase(taskProperties.getDatabase());
        task.setTableName(taskProperties.getTableName());
        task.setPrimaryKey(taskProperties.getPrimaryKey());
        task.setFields(taskProperties.getFields());
        task.setTargetIndex(taskProperties.getTargetIndex());
        task.setSourceTimeZone(taskProperties.getSourceTimeZone());
        return task;
    }

    /** 组合固定任务定义和管道运行状态。 */
    @Override
    public TaskVO get() {
        TaskVO task = new TaskVO();
        task.setDefinition(definition());
        task.setRuntime(requireData(pipelineClient.status()));
        return task;
    }

    /** 通知管道启动商品同步并返回运行状态。 */
    @Override
    public PipelineVO start() { return requireData(pipelineClient.start()); }

    /** 通知管道停止商品同步并返回运行状态。 */
    @Override
    public PipelineVO stop() { return requireData(pipelineClient.stop()); }

    /** 返回商品索引名称，以及管道是否完成初始化。 */
    /**
     * I-02：查询服务来问"查哪个索引、现在能不能查"。
     *
     * 这个方法自己不查数据库、不查 ES，只做两件事：
     * ① 向管道服务要一次运行状态（跨服务 HTTP）
     * ② 把状态里的 initialized 和本地配置里的索引名拼成 RouteVO 返回
     *
     * 调用方是查询服务（8083）的 ScheduleClient.route()。
     */
    @Override
    public RouteVO route() {
        // 第 1 步：问管道服务"现在跑到哪一步了"。
        // pipelineClient 是 Feign 客户端，这一行实际会发一条
        // GET http://127.0.0.1:8082/internal/v1/pipeline/status。
        // 返回的 Result<PipelineVO> 外面还包着一层，所以下一步要拆。
        PipelineVO runtime = requireData(pipelineClient.status());

        // 第 2 步：建一个空的 RouteVO，就两个字段。
        RouteVO route = new RouteVO();

        // 第 3 步：填索引名。
        // 值来自调度服务自己的 TaskProperties，默认是 "synchron-product"，
        // 不是从管道那边拿的。索引名属于"任务怎么配的"，不随运行状态变。
        route.setTargetIndex(taskProperties.getTargetIndex());

        // 第 4 步：填"能不能查"。
        // 值来自上一步拆出来的 PipelineVO 里的 initialized 字段。
        // 这个字段的类型是 Boolean（包装类型），不是 boolean（基本类型），
        // 所以它有三种可能：
        //   true  = 首次全量已经做完，可以查
        //   false = 首次全量还没做完
        //   null  = 管道那边读不到 pipeline_run 这一行，状态未知
        // 这里原样传下去，不做判断。判断交给调用方（查询服务）去分三种情况处理。
        route.setReadable(runtime.getInitialized());

        return route;
    }

    /** 远端失败时明确报错，不能把失败响应当作成功数据。 */
    private <T> T requireData(Result<T> result) {
        if (result == null || !Integer.valueOf(1).equals(result.getCode()) || result.getData() == null) {
            throw new BizException(503, "管道未返回有效结果");
        }
        return result.getData();
    }
}
