package com.example.server.config;

import lombok.Data;

/**
 * 服务器配置
 * 
 * 包含 Netty 线程池、数据库连接等配置参数
 */
@Data
public class ServerConfig {
    
    // ============ Netty 配置 ============
    
    /**
     * 服务器端口
     */
    private int port = 8080;
    
    /**
     * Boss 线程数 - 负责接受连接
     */
    private int bossThreads = 1;
    
    /**
     * Worker 线程数 - 负责 I/O 读写
     */
    private int workerThreads = Runtime.getRuntime().availableProcessors() * 2;
    
    // ============ 业务线程池配置 ============
    
    /**
     * 业务逻辑线程池大小
     * 用于处理 Mono/Flux 中的业务逻辑
     */
    private int businessThreads = Runtime.getRuntime().availableProcessors() * 4;
    
    /**
     * 业务线程池队列大小
     */
    private int businessQueueSize = 1024;
    
    // ============ 数据库配置 ============
    
    /**
     * 数据库 URL (R2DBC)
     */
    private String databaseUrl = "r2dbc:postgresql://localhost:5432/reactor_db";
    
    /**
     * 数据库用户名
     */
    private String databaseUsername = "postgres";
    
    /**
     * 数据库密码
     */
    private String databasePassword = "postgres";
    
    /**
     * 数据库连接池大小
     */
    private int dbPoolSize = 10;
    
    // ============ HTTP Client 配置 ============
    
    /**
     * 外部服务基础 URL
     */
    private String externalServiceUrl = "http://localhost:9000";
    
    /**
     * HTTP 连接超时 (毫秒)
     */
    private int httpConnectTimeout = 5000;
    
    /**
     * HTTP 读取超时 (毫秒)
     */
    private int httpReadTimeout = 10000;
    
    /**
     * 加载配置
     * 实际项目中可以从配置文件读取
     */
    public static ServerConfig load() {
        ServerConfig config = new ServerConfig();
        
        // 从系统属性或环境变量中读取配置（可选）
        String portEnv = System.getenv("SERVER_PORT");
        if (portEnv != null) {
            config.setPort(Integer.parseInt(portEnv));
        }
        
        return config;
    }
}
