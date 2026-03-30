package com.example.server.bootstrap;

import com.example.server.config.ServerConfig;
import com.example.server.handler.HttpRequestHandler;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpServerExpectContinueHandler;
import io.netty.handler.timeout.IdleStateHandler;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.TimeUnit;

/**
 * Netty 服务器启动引导类
 * 
 * 负责初始化和启动 Netty 服务器
 * - Boss Group: 接受新的连接请求
 * - Worker Group: 处理已接受连接的 I/O 操作
 * 
 * @see ServerConfig
 */
@Slf4j
public class NettyServerBootstrap {

    private final ServerConfig config;
    
    // Boss EventLoopGroup - 负责接受客户端连接
    private EventLoopGroup bossGroup;
    
    // Worker EventLoopGroup - 负责处理客户端的读写请求
    private EventLoopGroup workerGroup;
    
    public NettyServerBootstrap(ServerConfig config) {
        this.config = config;
    }
    
    /**
     * 启动服务器
     * 
     * 主要步骤：
     * 1. 创建 Boss 和 Worker EventLoopGroup
     * 2. 配置 ServerBootstrap
     * 3. 绑定端口并等待
     */
    public void start() throws InterruptedException {
        // 初始化线程组
        bossGroup = new NioEventLoopGroup(config.getBossThreads());
        workerGroup = new NioEventLoopGroup(config.getWorkerThreads());
        
        // 创建服务器启动引导
        ServerBootstrap bootstrap = new ServerBootstrap();
        
        // 配置参数
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        // 初始化 Channel 管道
                        ch.pipeline()
                            // 空闲状态检测（可选）
                            .addLast(new IdleStateHandler(60, 30, 0, TimeUnit.SECONDS))
                            
                            // HTTP 编解码器
                            .addLast(new HttpServerCodec())
                            // HTTP 期望继续处理器（支持 100 Continue）
                            .addLast(new HttpServerExpectContinueHandler())
                            // HTTP 对象聚合器 - 将分片的 HTTP 消息聚合成完整的请求
                            .addLast(new HttpObjectAggregator(1024 * 1024)) // 最大 1MB
                            
                            // 自定义业务处理器 - 核心逻辑在这里
                            .addLast(new HttpRequestHandler());
                    }
                })
                // TCP 参数配置
                .option(ChannelOption.SO_BACKLOG, 128)  // 等待连接队列大小
                .childOption(ChannelOption.SO_KEEPALIVE, true)  // 保持连接
                .childOption(ChannelOption.TCP_NODELAY, true);  // 禁用 Nagle 算法
        
        log.info("正在绑定端口 {}...", config.getPort());
        
        // 绑定端口并同步等待
        ChannelFuture future = bootstrap.bind(config.getPort()).sync();
        
        // 等待服务器关闭
        future.channel().closeFuture().sync();
    }
    
    /**
     * 优雅关闭
     * 
     * 释放所有资源
     */
    public void shutdown() {
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        log.info("Netty 服务器已关闭");
    }
}
