package com.example.server;

import com.example.server.config.ServerConfig;
import com.example.server.bootstrap.NettyServerBootstrap;
import com.example.server.scheduler.SchedulerManager;
import lombok.extern.slf4j.Slf4j;

/**
 * 应用程序主入口
 * 
 * 这个非阻塞服务器的核心架构：
 * 1. Netty 作为 NIO 框架处理网络 I/O
 * 2. Reactor (Mono/Flux) 进行响应式编程
 * 3. R2DBC 实现非阻塞数据库访问
 * 4. WebClient 实现非阻塞外部服务调用
 * 5. 自定义线程池处理业务逻辑
 * 
 * @author Example
 */
@Slf4j
public class Application {

    public static void main(String[] args) {
        log.info("=== 启动 Mini Reactor Server ===");
        
        // 加载配置
        ServerConfig config = ServerConfig.load();
        log.info("服务器配置：端口={}, 工作线程数={}, 业务线程数={}", 
            config.getPort(), config.getBossThreads(), config.getWorkerThreads());
        
        // 初始化调度器管理器
        SchedulerManager.init(config);
        
        // 注册 JVM 关闭钩子
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("正在关闭服务器...");
            SchedulerManager.shutdown();
        }));
        
        // 启动 Netty 服务器
        try {
            NettyServerBootstrap bootstrap = new NettyServerBootstrap(config);
            bootstrap.start();
            log.info("服务器启动成功！监听端口：{}", config.getPort());
            log.info("=== 服务器运行中，按 Ctrl+C 停止 ===");
        } catch (Exception e) {
            log.error("服务器启动失败", e);
            System.exit(1);
        }
    }
}
