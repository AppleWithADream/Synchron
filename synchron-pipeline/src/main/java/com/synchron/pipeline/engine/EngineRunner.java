package com.synchron.pipeline.engine;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.synchron.common.exception.BizException;
import com.synchron.model.dto.TaskDTO;
import com.synchron.model.vo.PipelineVO;
import com.synchron.pipeline.client.ScheduleClient;
import com.synchron.pipeline.entity.PipelineRun;
import com.synchron.pipeline.mapper.PipelineRunMapper;
import io.debezium.embedded.Connect;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import io.debezium.engine.format.ChangeEventFormat;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.Synchronized;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.connect.source.SourceRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.sql.SQLException;
import java.util.Properties;
import java.util.concurrent.*;

/**
 * 引擎功能包：只管“引擎怎么启动、怎么关闭、现在什么状态”。
 * 它不处理商品数据，商品数据的处理在 ChangeConsumer 里。
 * 整个进程里只会存在一台引擎，所以这里不需要 Map，一个字段就够了。
 */
@Slf4j
@Component
public class EngineRunner {

    /** 本任务在 pipeline_run 表里的固定主键，只有一行，写死 1。 */
    private static final long PIPELINE_RUN_ID = 1L;

    /** 引擎收到事件后调谁。这里注入的是 ChangeConsumer。 */
    @Autowired
    private ChangeConsumer changeConsumer;

    /**
     * 管理表 pipeline_run 的操作入口，用来写 last_error 那一列。
     * required = false 是必须的：只有 local 那套配置才会连管理库、才会扫描 Mapper，
     * 别的环境里这个对象是 null，写成强制注入会直接起不来。
     */
    @Autowired(required = false)
    private PipelineRunMapper pipelineRunMapper;

    /**
     * 一个只有 1 条线程的线程池，专门用来跑引擎。
     * 为什么要单独开线程：Debezium 引擎的 run() 是死循环（一直读 binlog），
     * 如果放在 HTTP 请求线程里跑，点“启动”这个接口就永远返回不了。
     */
    private final ExecutorService executor = Executors.newSingleThreadExecutor(task -> {
        // 下面这三行不是“执行任务”，是“告诉线程池：开线程的时候按我说的方式开”
        // task 就是将来提交进来的那个引擎任务（一个会一直循环跑的 Runnable）
        Thread thread = new Thread(task, "synchron-debezium"); // 给线程起个名字，出问题时日志里好认
        thread.setDaemon(true);   // 守护线程：主程序退出时它自动结束，不会挂在后台偷偷跑
        return thread;
    });

    /** 当前这台引擎对象。null = 没有引擎。 */
    private DebeziumEngine<RecordChangeEvent<SourceRecord>> engine;

    /** 引擎跑在后台线程里的那个“任务句柄”。用它判断线程还在不在跑，也用它等线程退出。 */
    private Future<?> future;

    /** 当前状态：// STOPPED=已停止 / INITIALIZING=初始化中 / RUNNING=运行中 / ERROR=出错  只存在内存里，进程重启就回到 STOPPED。 */
    private String state = "STOPPED";

    /** 最近一次错误原因（不含密码）。现在表示“还没恢复的采集故障”，进 RUNNING 时才清。 */
    private String lastError;

    /**
     * 本进程是否成功进入过 RUNNING。
     * 用来挡住数据库里那条没清干净的旧错误：
     *   如果这一次已经成功跑起来过，那“上次的故障”就已经被解决了，
     *   哪怕清库那一步失败了，也不该再把它翻出来给用户看。
     * 只在进程内有效，进程重启就回到 false —— 那时数据库里的值才是唯一线索。
     */
    private boolean reachedRunning;

    /**
     * 标记“正在进行主动停止”。
     * 作用：引擎退出时会回调 completed()，得靠这个标记区分
     * “是我喊停的”（正常，不算错）还是“它自己挂的”（异常，要报 ERROR）。
     */
    private boolean stopping;

    /**
     * 启动引擎。
     * 返回值是刚设进去的状态（INITIALIZING）。
     * 加了 synchronized：多个 HTTP 请求同时点启动时，只有一个能进来建引擎。
     *
     * @param resuming true  = 首次全量已经做过，这次从恢复文件接着读，不会重扫全表；
     *                 false = 全新开始，引擎要先做一次全表快照。
     *                 注意：它不告诉引擎“读哪儿”，只告诉引擎“什么时候可以认为自己在正常跑”。
     */
    public synchronized String start(Properties properties, boolean resuming) {
        // 有人在停的时候不能再起，否则两台引擎抢同一个 offsets.dat，文件会被写坏
        if (stopping) {
            throw new BizException(409, "引擎正在停止中，请稍等");
        }
        // future 没结束说明后台线程还活着，直接返回现状，不建第二台
        if (future != null && !future.isDone()) {
            return state;
        }

        try {
            // 参数、事件处理器、退出回调、ConnectorCallback 四样挂齐才 build
            engine = DebeziumEngine.create(ChangeEventFormat.of(Connect.class))
                // 21 项参数，来自 PipelineServiceImpl
                .using(properties)
                // ChangeConsumer 没有 using 重载，只能走 notifying
                .notifying(changeConsumer)
                // 引擎退出时回调，用来区分"主动停"和"自己崩"
                .using(this::completed)
                .using(new DebeziumEngine.ConnectorCallback() {
                    // 引擎连上 MySQL、开始取事件的那一刻被调
                    @Override
                    public void pollingStarted() {
                        // 恢复启动没有快照结束通知，只能在这里翻 RUNNING
                        if (resuming) {
                            markRunning();
                        }
                    }
                })
                .build();
            // 先改状态再提交：反了会出现回调已经在跑、状态却还是 STOPPED
            state = "INITIALIZING";
            // 交给线程池，返回的 future 后面用来判活、也用来等它退出
            future = executor.submit(engine);
        } catch (RuntimeException e) {
            // 先留日志，堆栈只有这里有
            log.error("采集引擎创建失败", e);
            // 建到一半的对象也要关，不然它内部的线程可能已经起来了
            if (engine != null) {
                try {
                    engine.close();
                } catch (Exception ignored) {
                    // 清理失败不能盖掉原始异常，让它静默
                }
            }
            // 清掉残留引用，下次启动按"没有引擎"处理
            engine = null;
            // 先定义再用：同一句话要进数据库，也要进抛给调用方的消息
            String message = "采集引擎创建失败，请检查本地日志";
            recordError(message);
            // 不抛就变成 HTTP 200 + status:ERROR，失败伪装成成功
            throw new BizException(503, message);
        }
        return state;

    }

    /**
     * 停止引擎，并且“等到线程真的退出”才返回。
     * 为什么不能只调 close()：close() 只是“喊一声别干了”，
     * 引擎可能正在处理一批数据，得处理完才停。
     * 只喊完就返回 STOPPED，等于骗前端。
     */
    public void stop() {
        DebeziumEngine<RecordChangeEvent<SourceRecord>> engineToStop;
        Future<?> futureToStop;

        synchronized (this) {
            // 已经有人在停，第二次点停止不该再清理一遍，直接拒
            if (stopping) {
                throw new BizException(409, "引擎正在停止中，请稍等");
            }
            // future 为空或已结束，说明根本没有活着的引擎，下面就没活可干
            if (future == null || future.isDone()) {
                // 顺手把引用清干净，避免下次启动看到一个已死的对象
                engine = null;
                future = null;
                // 状态落成已停止，这是唯一一次"没什么可停也算停好了"的地方
                state = "STOPPED";
                return;
            }
            // 先打标记：start 靠它拒绝新请求，completed 靠它区分主动停和自己崩
            stopping = true;
            // 锁内只取快照，锁外只操作这份快照，不再读字段
            engineToStop = engine;
            futureToStop = future;
        }

        try {
            // 发停止请求：它跑完手上这批、把位点刷盘，才会退
            engineToStop.close();
            // 等它真的退出，最多 10 秒；退得快就立刻返回，不是固定等满
            futureToStop.get(10, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            // 10 秒没退，引擎可能卡在某批数据里，也可能位点刷不动
            log.error("引擎停止超时", e);
            failStop("引擎停止超时");
        } catch (InterruptedException e) {
            // 是这条 HTTP 线程被中断，不是引擎的错，比如服务正在关停
            log.error("引擎停止被中断", e);
            try {
                failStop("引擎停止被中断");
            } finally {
                // catch 会把中断标记清掉，这里补回去，上层才知道有人叫过停
                Thread.currentThread().interrupt();
            }
        } catch (Exception e) {
            // close 的 IOException、get 的 ExecutionException 都落这里
            log.error("引擎停止时出错", e);
            failStop("引擎停止时出错");
        }
        // 只有三段都顺利过了才走到这，说明线程真退出了
        synchronized (this) {
            // 清引用：下次启动按"没有引擎"处理
            engine = null;
            future = null;
            // 状态落成已停止，前端看到的是真的停了
            state = "STOPPED";
            // 复位标记，否则以后 start 和 stop 都会被 409 挡死
            stopping = false;
            // 清错误：下次启动时按"没有错误"处理
            lastError = null;
            // 持久化错误：下次启动时按"没有错误"处理
            persistLastError(lastError);
        }

    }


    /** 返回真实的运行状态。不是根据“有没有人点过启动”猜的，是引擎确实在跑才叫 RUNNING。 */
    public synchronized String state() {
        return state;
    }

    /**
     * 把“现在该显示什么状态、该显示哪条错误”算好，交给 HTTP 接口用。
     *
     * 为什么这段逻辑从 PipelineServiceImpl 搬到这里：
     *   因为“该不该显示数据库里那条旧错误”取决于两个只存在内存里的东西——
     *   lastError（这一次的错误）和 reachedRunning（本进程有没有成功跑起来过）。
     *   这两个只有 EngineRunner 自己知道，外面拿不到，所以让它自己算。
     *
     * 判断顺序：
     *   ① 内存里有错误 → 就用内存的。这是最近一次真实故障，最准。
     *   ② 内存没错误，而且本进程还没成功跑起来过，状态又是 STOPPED
     *      → 说明是刚启动进程，内存一片空白，这时库里的旧错误是唯一线索，拿出来显示。
     *   ③ 其它情况 → 不显示错误。已经跑起来过就说明旧账已经结清，不该再翻出来。
     *
     * @param storedError 数据库 pipeline_run.last_error 那一列的值，没有就是 null
     */
    public synchronized PipelineVO status(String storedError) {
        PipelineVO result = new PipelineVO();
        result.setStatus(state);

        if (lastError != null) {
            // ① 这一次的真实故障，优先
            result.setLastError(lastError);
        } else if (!reachedRunning && "STOPPED".equals(state)) {
            // ② 刚重启进程，内存空的，只能靠数据库里那条没恢复的旧错误
            result.setLastError(storedError);
        }

        // 把最近一次成功处理的 binlog 位点也带上。纯展示，不参与恢复：
        // 恢复靠 offsets.dat，跟这两个字段没关系。
        changeConsumer.fillDisplayPosition(result);
        return result;
    }

    /**
     * 把快照完成通知接到状态更新方法上。
     *
     * 为什么用这种方式，而不是让 ChangeConsumer 直接注入 EngineRunner：
     *   EngineRunner 已经注入了 ChangeConsumer，如果 ChangeConsumer 再反过来注入 EngineRunner，
     *   两个类互相等着对方，Spring 启动时会直接失败。
     *   这里改成单向：由 EngineRunner 主动把自己的 markRunning 方法交过去，
     *   ChangeConsumer 只存一个 Runnable，不需要认识 EngineRunner 这个类。
     *
     * @PostConstruct 的含义：Spring 把这个对象建好、依赖都注入完之后，立刻执行这个方法一次。
     * 所以执行到这里时，changeConsumer 一定已经有值了，可以放心调用它。
     */
    @PostConstruct
    public void connectSnapshotCompletedCallback() {
        changeConsumer.setSnapshotCompletedCallback(this::markRunning);
    }

    /**
     * 把运行状态从 INITIALIZING 改成 RUNNING。
     *
     * 现在有两个地方会调它：
     * ① ChangeConsumer 把 initialized 改成 1 之后 —— 首次全量的正常路径；
     * ② 恢复启动时，引擎的 pollingStarted() 回调 —— 那条路径不会再有快照结束通知。
     */
    private synchronized void markRunning() {
        if (!stopping && "INITIALIZING".equals(state)) {    // 只在“启动流程还没走完、也没人喊停”时才允许翻
            lastError = null;                               // 先清内存：上一轮那条错误不该继续显示
            persistLastError(null);                         // 再清库里的 last_error，两处必须一起清空
            state = "RUNNING";                              // 状态对外可见，放在清理之后
            reachedRunning = true;                          // 最后置：等于宣告“旧账已结清”
        }

    }

    /**
     * 引擎退出时的回调（由引擎自己调）。
     * 只有“不是我们主动停的”才算错误。
     * `success`：引擎判断自己这次退出算不算正常结束
     * `message`：引擎的说明文字，可能是 `null`
     * `error`：真正的异常对象，可能是 `null`
     */
    private synchronized void completed(boolean success, String message, Throwable error) {
        // 主动停止也会走到这里，但错误已经由 stop() 的三个 catch 记过了，让路不重复记
        if (stopping) {
            return;
        }
        // message 是引擎给的说明，error 放最后才会打印堆栈；两者都可能是 null
        log.error("采集引擎非主动停止：{}", message, error);
        // 引擎没给说明时用兜底文案，否则 last_error 会被写成 null，等于没记
        recordError(message == null ? "采集引擎非主动停止，请检查本地日志" : message);
    }


    /**
     * 停止失败时的统一处理：状态留 ERROR、抛出异常、但不清空 engine 引用。
     * 为什么不清空：如果引擎还活着，清空引用就等于“假装它不在了”，
     * 下次点启动会起第二台，两个引擎抢同一个 offsets.dat，数据就乱了。
     */
    private synchronized void failStop(String message) {
        stopping = false;
        recordError(message);
        throw new BizException(503, message);
    }

    /**
     * 记一次真实故障：先落内存，再尽量写进管理库。
     * 三个出错的地方（启动失败、引擎意外退出、停止失败）都走这里，
     * 保证“内存里显示的和库里记的是同一条”。
     */
    private synchronized void recordError(String message) {
        state = "ERROR";
        lastError = message;
        persistLastError(message);
    }

    /**
     * 只改 pipeline_run.last_error 这一列。
     *
     * 为什么不用 updateById：那样是把整行对象写回去，
     * 会把别人刚改过的 initialized 覆盖成旧值。这里用 set(...) 明确只动一列，
     * 谁改谁的那一列，两边互不干扰。
     *
     * message 传 null 表示清空这一列。必须用 set(..., null) 这种写法，
     * updateById 遇到 null 字段会当成“不用改”，一条 SQL 都不会生成，等于没清。
     *
     * 为什么异常里只打 SQLState 不打 message：SQLException 的 message 可能带 JDBC 连接串
     * （含账号密码），写进日志就等于泄密。错误码足够判断方向，完整堆栈留给 debug 级别。
     */
    private void persistLastError(String message) {

        // 这个环境没连管理库（非 local），根本没有表可写，直接跳过。
        // 注意是 return，不是抛异常：落库只是“记一笔”，没有库也不该让调用方失败。
        if (pipelineRunMapper == null) {
            return;
        }

        // 整段包 try：这件事必须做到“失败也无所谓”。
        // 调用它的三个地方（启动失败、引擎崩溃、停止失败）都在处理别的事，
        // 这里把异常放出去会把那些流程直接打断——
        // 比如 failStop 后面还要抛 503，被这一搅就变成另一个异常了。
        try {
            // 发一条 UPDATE，只改 last_error 这一列，条件只有“id = 1”。
            // update 的第一个参数传 null：表示不用实体对象，改哪行、改哪列全靠第二个参数说。
            // 这是 MyBatis-Plus 支持的写法，配合下面这种条件构造器用。
            int updated = pipelineRunMapper.update(Wrappers.<PipelineRun>lambdaUpdate()
                // WHERE id = 1 —— pipeline_run 全表就这一行，主键固定 1，没有自增。
                // getId 是方法引用，编译期就知道对应哪个属性，写错列名字母会直接编译不过。
                .eq(PipelineRun::getId, PIPELINE_RUN_ID)
                // SET last_error = ? —— 但只动这一列，完全不碰 initialized。
                // 这一句和 ChangeConsumer.markInitialized 里那句 “只 SET initialized”，
                // 两边各改各的列，就不会互相覆盖。
                .set(PipelineRun::getLastError, message));

            // updated 是“匹配到几行”。MySQL 默认报的是匹配行数（不是改变行数），
            // 所以只要 id=1 那行还在，这里就是 1；值没变也照样报 1。
            // 只有“想写一条错误，结果一行都没匹配到”，才说明这行记录不见了。
            if (updated == 0 && message != null) {
                // 为什么要判 message != null：message 是 null 时这次是“清空”，
                // 清空发生在恢复成功之后，属于正常收尾，这时候报 warn 只会让人以为出问题了。
                // 只有真想写一条错误却没写进去，才值得提醒去看看那行记录还在不在。
                log.warn("任务 {} 的错误记录未更新", PIPELINE_RUN_ID);
            }

            // RuntimeException 是 MyBatis 抛异常的方式：连不上库、SQL 语法错、表不存在，
            // 最后都被包成 RuntimeException 的子类。它不是“必须处理”的受检异常，
            // 不抓的话会一路冒出去，把外面那些流程打断，所以必须在这里截住。
        } catch (RuntimeException e) {
            // MyBatis 的异常经常套好几层（Spring 的、MyBatis 的、最里层才是 SQLException），
            // 直接拿 e 判类型往往判不到真正的起因，所以先剥到最里层那一层。
            Throwable cause = NestedExceptionUtils.getMostSpecificCause(e);

            if (cause instanceof SQLException sqlException) {
                // 拿到了真正的 SQL 异常，只打两个码，都不含敏感信息：
                //   SQLState：标准分类，42 开头是语法/对象问题，08 开头是连接问题
                //   错误码：MySQL 自己的编号，1045 是账号密码错，1146 是表/库不存在
                // 故意不打 getMessage()：那条消息里有时会带 JDBC 连接串，里面有账号密码，
                // 写进日志文件就等于把密码泄在磁盘上。
                log.warn("更新任务 {} 的 last_error 失败，SQLState={}，错误码={}",
                    PIPELINE_RUN_ID, sqlException.getSQLState(), sqlException.getErrorCode());
            } else {
                // 不是 SQL 这一层的毛病（比如空指针、线程池已关闭），只能报个类型名
                log.warn("更新任务 {} 的 last_error 失败，原因类型={}",
                    PIPELINE_RUN_ID, cause.getClass().getSimpleName());
            }

            // 上面两条只说“错在哪一类”，没说“错在哪一行代码”。
            // 完整堆栈单独放这一条，级别是 debug：
            //   平时 info 级别看不到，不会刷屏；
            //   真出问题时把 pipeline 的日志级别调到 debug，就能拿到全栈。
            // 最后一个参数传 e（不是 {} 占位符），SLF4J 见到异常对象会自己打堆栈。
            log.debug("更新任务 {} 的 last_error 失败", PIPELINE_RUN_ID, e);
        }
    }


    /** 服务关闭时（IDEA 点“停止运行”）自动执行：先关引擎，再关线程池。 */
    @PreDestroy
    public void destroy() {
        try {
            stop();
        } finally {
            executor.shutdown();    // 线程池也关掉，避免残留线程
        }
    }
}
