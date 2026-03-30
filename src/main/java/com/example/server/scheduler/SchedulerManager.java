package com.example.server.scheduler;

import com.example.server.config.ServerConfig;
import lombok.extern.slf4j.Slf4j;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 调度器管理器
 * 
 * 管理整个应用程序使用的所有 Reactor Scheduler
 * 
 * Reactor Scheduler 是对 ExecutorService 的封装，用于控制异步任务的执行线程
 * 
 * 关键概念：
 * 1. Schedulers.boundedElastic() - 适合阻塞操作（如 I/O）
 * 2. Schedulers.parallel() - 适合 CPU 密集型计算
 * 3. Schedulers.immediate() - 在当前线程执行
 * 4. 自定义 Scheduler - 根据业务需求定制
 * 
 * 本服务器使用策略：
 * - Netty EventLoop: 处理网络 I/O（由 Netty 管理）
 * - BoundedElastic: 数据库访问、外部服务调用
 * - Business Scheduler: 业务逻辑处理
 */
@Slf4j
public class SchedulerManager {

    /**
     * 业务逻辑调度器
     * 用于处理耗时的业务逻辑，避免阻塞 Netty I/O 线程
     */
    private static Scheduler businessScheduler;
    
    /**
     * 数据库访问调度器
     * 用于 R2DBC 相关的操作
     */
    private static Scheduler databaseScheduler;
    
    /**
     * 外部服务调用调度器
     * 用于 HTTP Client 等外部调用
     */
    private static Scheduler externalScheduler;

    /**
     * 初始化所有调度器
     * 
     * 应该在应用启动时调用一次
     */
    public static void init(ServerConfig config) {

        
        log.info("初始化调度器...");
        
        // 创建业务调度器
        // 使用固定大小的线程池，适合 CPU 密集型任务
        ExecutorService businessExecutor = Executors.newFixedThreadPool(
            config.getBusinessThreads(),
            new NamedThreadFactory("business-pool")
        );
        businessScheduler = Schedulers.fromExecutorService(businessExecutor);
        
        log.info("业务调度器已创建：线程数={}", config.getBusinessThreads());
        
        // 数据库调度器使用 boundedElastic
        // 它会根据需要创建线程，适合 I/O 密集型任务
        databaseScheduler = Schedulers.boundedElastic();
        log.info("数据库调度器已创建 (boundedElastic)");
        
        // 外部服务调度器也使用 boundedElastic
        externalScheduler = Schedulers.boundedElastic();
        log.info("外部服务调度器已创建 (boundedElastic)");
        
        log.info("所有调度器初始化完成");
    }

    /**
     * 获取业务调度器
     * 
     * @return Scheduler 用于业务逻辑处理
     */
    public static Scheduler getBusinessScheduler() {
        if (businessScheduler == null) {
            throw new IllegalStateException("调度器未初始化");
        }
        return businessScheduler;
    }

    /**
     * 获取数据库调度器
     * 
     * @return Scheduler 用于数据库操作
     */
    public static Scheduler getDatabaseScheduler() {
        if (databaseScheduler == null) {
            throw new IllegalStateException("调度器未初始化");
        }
        return databaseScheduler;
    }

    /**
     * 获取外部服务调度器
     * 
     * @return Scheduler 用于外部服务调用
     */
    public static Scheduler getExternalScheduler() {
        if (externalScheduler == null) {
            throw new IllegalStateException("调度器未初始化");
        }
        return externalScheduler;
    }

    /**
     * 关闭所有调度器
     * 
     * 在应用关闭时释放资源
     */
    public static void shutdown() {
        log.info("关闭调度器...");
        
        if (businessScheduler != null) {
            try {
                businessScheduler.dispose();
                log.info("业务调度器已关闭");
            } catch (Exception e) {
                log.error("关闭业务调度器失败", e);
            }
        }
        
        if (databaseScheduler != null) {
            try {
                databaseScheduler.dispose();
                log.info("数据库调度器已关闭");
            } catch (Exception e) {
                log.error("关闭数据库调度器失败", e);
            }
        }
        
        if (externalScheduler != null) {
            try {
                externalScheduler.dispose();
                log.info("外部服务调度器已关闭");
            } catch (Exception e) {
                log.error("关闭外部服务调度器失败", e);
            }
        }
        
        log.info("所有调度器已关闭");
    }

    /**
     * 自定义线程工厂
     * 为线程设置有意义的名称，便于调试和监控
     */
    static class NamedThreadFactory implements ThreadFactory {
        private final String namePrefix;
        private final AtomicInteger threadNumber = new AtomicInteger(1);
        
        NamedThreadFactory(String namePrefix) {
            this.namePrefix = namePrefix;
        }
        
        @Override
        public Thread newThread(Runnable r) {
            Thread thread = new Thread(r);
            thread.setName(namePrefix + "-thread-" + threadNumber.getAndIncrement());
            thread.setDaemon(false);
            thread.setUncaughtExceptionHandler((t, e) -> 
                log.error("线程 {} 发生未捕获异常", t.getName(), e)
            );
            return thread;
        }
    }
}
