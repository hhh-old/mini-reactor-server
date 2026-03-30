package com.example.server.repository;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.*;
import io.netty.handler.timeout.ReadTimeoutHandler;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * 原生 Netty 实现的非阻塞 HTTP 客户端
 * 
 * 这个类展示了 Reactor Netty 底层的实现原理：
 * 1. 使用 NioEventLoopGroup 处理 I/O
 * 2. 使用 ChannelFuture 和回调处理异步结果
 * 3. 手动构建 HTTP 请求和解析响应
 * 4. 将回调式 API 转换为 Mono/Flux
 * 
 * 对比 Reactor Netty：
 * - Reactor Netty: httpClient.get().uri(url).responseContent()... (高级 API)
 * - 原生 Netty: Bootstrap + Channel + ChannelFuture (底层 API)
 */
@Slf4j
public class NativeNettyHttpClient {

    private final EventLoopGroup eventLoopGroup;
    private final Duration timeout;

    public NativeNettyHttpClient() {
        // 创建事件循环组（可以是单线程）
        this.eventLoopGroup = new NioEventLoopGroup(1);
        this.timeout = Duration.ofSeconds(10);
        log.info("原生 Netty HTTP 客户端初始化完成");
    }

    /**
     * GET 请求（回调方式）
     * 
     * @param url 完整的 URL
     * @param callback 回调函数，接收响应体或错误
     */
    public void get(String url, HttpResponseCallback callback) {
        try {
            URI uri = new URI(url);
            String host = uri.getHost();
            int port = uri.getPort() != -1 ? uri.getPort() : 80;
            String path = uri.getPath().isEmpty() ? "/" : uri.getPath();
            
            log.debug("发起 GET 请求：{}://{}:{}{}", uri.getScheme(), host, port, path);
            
            // 创建 Bootstrap
            Bootstrap bootstrap = new Bootstrap();
            bootstrap.group(eventLoopGroup)
                    .channel(NioSocketChannel.class)
                    .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) timeout.toMillis())
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ch.pipeline()
                                // 添加读超时处理器
                                .addLast("readTimeout", new ReadTimeoutHandler(timeout.getSeconds(), TimeUnit.SECONDS))
                                // HTTP 编解码器
                                .addLast("codec", new HttpClientCodec())
                                // 聚合器（将分片的 HTTP 消息聚合成完整的）
                                .addLast("aggregator", new HttpObjectAggregator(1024 * 1024)) // 最大 1MB
                                // 自定义处理器
                                .addLast("handler", new SimpleChannelInboundHandler<FullHttpResponse>() {
                                    @Override
                                    protected void channelRead0(ChannelHandlerContext ctx, FullHttpResponse msg) {
                                        try {
                                            // 提取响应内容
                                            ByteBuf content = msg.content();
                                            byte[] bytes = new byte[content.readableBytes()];
                                            content.readBytes(bytes);
                                            String responseBody = new String(bytes, StandardCharsets.UTF_8);
                                            
                                            // 检查 HTTP 状态码
                                            int statusCode = msg.status().code();
                                            if (statusCode >= 200 && statusCode < 300) {
                                                log.debug("请求成功，响应长度：{}", responseBody.length());
                                                callback.onSuccess(responseBody);
                                            } else {
                                                log.warn("HTTP 错误状态码：{}", statusCode);
                                                callback.onError(new RuntimeException("HTTP " + statusCode));
                                            }
                                        } catch (Exception e) {
                                            log.error("处理响应失败", e);
                                            callback.onError(e);
                                        } finally {
                                            ctx.close();
                                        }
                                    }

                                    @Override
                                    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                                        log.error("Channel 异常", cause);
                                        callback.onError(cause);
                                        ctx.close();
                                    }
                                });
                        }
                    });

            // 异步连接并发送请求
            ChannelFuture connectFuture = bootstrap.connect(host, port);
            
            // 连接成功后写入 HTTP 请求
            connectFuture.addListener((ChannelFutureListener) future -> {
                if (future.isSuccess()) {
                    Channel channel = future.channel();
                    
                    // 构建 HTTP GET 请求
                    HttpRequest request = new DefaultFullHttpRequest(
                        HttpVersion.HTTP_1_1,
                        HttpMethod.GET,
                        path
                    );
                    request.headers().set(HttpHeaderNames.HOST, host);
                    request.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                    request.headers().set(HttpHeaderNames.ACCEPT, "*/*");
                    request.headers().set(HttpHeaderNames.USER_AGENT, "Native-Netty-Client");
                    
                    // 写入请求
                    channel.writeAndFlush(request).addListener((ChannelFutureListener) writeFuture -> {
                        if (!writeFuture.isSuccess()) {
                            log.error("发送请求失败", writeFuture.cause());
                            callback.onError(writeFuture.cause());
                        }
                    });
                    
                    log.debug("HTTP 请求已发送");
                } else {
                    log.error("连接失败", future.cause());
                    callback.onError(future.cause());
                }
            });
            
        } catch (Exception e) {
            log.error("发起请求失败", e);
            callback.onError(e);
        }
    }

    /**
     * GET 请求（返回 Mono）
     * 
     * 这个方法展示了如何将回调式 API 转换为 Reactor 的 Mono
     * 这正是 Reactor Netty 内部做的事情！
     * 
     * @param url 完整的 URL
     * @return Mono<String> 响应体
     */
    public Mono<String> getMono(String url) {
        // 创建 Sinks（Reactor 的单次发射器）
        Sinks.One<String> sink = Sinks.one();
        
        // 使用回调方式发起请求
        get(url, new HttpResponseCallback() {
            @Override
            public void onSuccess(String responseBody) {
                // 回调成功时，通过 sink 发射数据
                // 这会将数据推送到 Mono 中
                sink.tryEmitValue(responseBody);
            }

            @Override
            public void onError(Throwable error) {
                // 回调失败时，通过 sink 发射错误
                sink.tryEmitError(error);
            }
        });
        
        // 返回 Mono，订阅时会触发上面的回调
        return sink.asMono()
            .timeout(timeout)
            .doOnSubscribe(subscription -> 
                log.debug("Mono 被订阅，开始执行请求")
            )
            .doOnSuccess(response -> 
                log.debug("Mono 完成，响应长度：{}", response.length())
            )
            .doOnError(error -> 
                log.error("Mono 错误", error)
            );
    }

    /**
     * POST 请求（回调方式）
     * 
     * @param url 完整的 URL
     * @param body 请求体
     * @param callback 回调函数
     */
    public void post(String url, String body, HttpResponseCallback callback) {
        try {
            URI uri = new URI(url);
            String host = uri.getHost();
            int port = uri.getPort() != -1 ? uri.getPort() : 80;
            String path = uri.getPath().isEmpty() ? "/" : uri.getPath();
            
            log.debug("发起 POST 请求：{}://{}:{}{}", uri.getScheme(), host, port, path);
            
            Bootstrap bootstrap = new Bootstrap();
            bootstrap.group(eventLoopGroup)
                    .channel(NioSocketChannel.class)
                    .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) timeout.toMillis())
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ch.pipeline()
                                .addLast("readTimeout", new ReadTimeoutHandler(timeout.getSeconds(), TimeUnit.SECONDS))
                                .addLast("codec", new HttpClientCodec())
                                .addLast("aggregator", new HttpObjectAggregator(1024 * 1024))
                                .addLast("handler", new SimpleChannelInboundHandler<FullHttpResponse>() {
                                    @Override
                                    protected void channelRead0(ChannelHandlerContext ctx, FullHttpResponse msg) {
                                        try {
                                            ByteBuf content = msg.content();
                                            byte[] bytes = new byte[content.readableBytes()];
                                            content.readBytes(bytes);
                                            String responseBody = new String(bytes, StandardCharsets.UTF_8);
                                            
                                            int statusCode = msg.status().code();
                                            if (statusCode >= 200 && statusCode < 300) {
                                                log.debug("POST 请求成功");
                                                callback.onSuccess(responseBody);
                                            } else {
                                                callback.onError(new RuntimeException("HTTP " + statusCode));
                                            }
                                        } catch (Exception e) {
                                            callback.onError(e);
                                        } finally {
                                            ctx.close();
                                        }
                                    }

                                    @Override
                                    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                                        callback.onError(cause);
                                        ctx.close();
                                    }
                                });
                        }
                    });

            ChannelFuture connectFuture = bootstrap.connect(host, port);
            
            connectFuture.addListener((ChannelFutureListener) future -> {
                if (future.isSuccess()) {
                    Channel channel = future.channel();
                    
                    // 构建 HTTP POST 请求
                    byte[] bodyBytes = body.getBytes(StandardCharsets.UTF_8);
                    FullHttpRequest request = new DefaultFullHttpRequest(
                        HttpVersion.HTTP_1_1,
                        HttpMethod.POST,
                        path,
                        Unpooled.wrappedBuffer(bodyBytes)
                    );
                    request.headers().set(HttpHeaderNames.HOST, host);
                    request.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                    request.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
                    request.headers().set(HttpHeaderNames.CONTENT_LENGTH, bodyBytes.length);
                    
                    channel.writeAndFlush(request).addListener((ChannelFutureListener) writeFuture -> {
                        if (!writeFuture.isSuccess()) {
                            callback.onError(writeFuture.cause());
                        }
                    });
                } else {
                    callback.onError(future.cause());
                }
            });
            
        } catch (Exception e) {
            callback.onError(e);
        }
    }

    /**
     * POST 请求（返回 Mono）
     */
    public Mono<String> postMono(String url, String body) {
        Sinks.One<String> sink = Sinks.one();
        
        post(url, body, new HttpResponseCallback() {
            @Override
            public void onSuccess(String responseBody) {
                sink.tryEmitValue(responseBody);
            }

            @Override
            public void onError(Throwable error) {
                sink.tryEmitError(error);
            }
        });
        
        return sink.asMono().timeout(timeout);
    }

    /**
     * 关闭客户端
     */
    public void close() {
        log.info("关闭原生 Netty HTTP 客户端");
        eventLoopGroup.shutdownGracefully();
    }

    /**
     * HTTP 响应回调接口
     * 
     * 这是传统的回调式异步编程模式
     */
    public interface HttpResponseCallback {
        /**
         * 成功时的回调
         * @param responseBody 响应体
         */
        void onSuccess(String responseBody);
        
        /**
         * 失败时的回调
         * @param error 错误信息
         */
        void onError(Throwable error);
    }
}
