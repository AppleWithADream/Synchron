package com.synchron.common.trace;

/**
 * 生成并校验请求标识；拒绝日志换行注入。
 */

public class TraceIds {
    // ThreadLocal，线程隔离存储traceId，每个线程独有一份
    private static final ThreadLocal<String> CURRENT = new ThreadLocal<>();

    // 私有构造，禁止实例化工具类
    private TraceIds() { }

    /**
     * 校验traceId格式，非法则自动生成UUID
     */
    public static String normalize(String candidate) {
        return candidate != null && candidate.matches("[A-Za-z0-9_-]{1,64}")
            ? candidate : java.util.UUID.randomUUID().toString();
    }

    /**
     * 设置当前线程的traceId
     */
    public static void set(String traceId) { CURRENT.set(traceId); }

    /**
     * 获取当前线程的traceId
     */
    public static String current() { return CURRENT.get(); }

    /**
     * 清理，防止ThreadLocal内存泄漏
     */
    public static void clear() { CURRENT.remove(); }
}
