package com.example.server.handler;

import com.example.server.model.HttpRequest;
import com.example.server.model.HttpResponse;
import com.example.server.router.BusinessRouter;
import com.example.server.scheduler.SchedulerManager;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.*;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;

/**
 * HTTP 请求处理器
 * 
 * 这是 Netty ChannelPipeline 中的核心处理器，负责：
 * 1. 接收 Netty 的 HTTP 请求对象
 * 2. 转换为内部 HttpRequest 模型
 * 3. 通过业务路由器处理请求（返回 Mono<HttpResponse>）
 * 4. 将响应写回客户端
 * 
 * 关键点：
 * - 整个处理流程是非阻塞的
 * - 使用 Reactor 的 Mono 进行异步编排
 * - 业务逻辑在专门的调度器上执行
 */
@Slf4j
public class HttpRequestHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private final BusinessRouter router = new BusinessRouter();

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
        // 1. 转换 Netty 请求为内部模型
        HttpRequest httpRequest = convertToInternalRequest(request, ctx);
        
        log.debug("收到请求：{} {}", httpRequest.getMethod(), httpRequest.getUri());
        
        // 2. 通过路由器处理请求（返回 Mono<HttpResponse>）
        // 关键：这里使用 Reactor 的 Mono 进行非阻塞处理
        Mono<HttpResponse> responseMono = router.route(httpRequest);
        
        // 3. 订阅并处理结果
        // 使用业务调度器执行回调，确保不会阻塞 I/O 线程
        responseMono
            .publishOn(SchedulerManager.getBusinessScheduler()) // 切换到业务线程池
            .doOnSuccess(response -> writeResponse(ctx, response)) // 成功回调
            .doOnError(error -> handleError(ctx, error)) // 错误回调
            .subscribe(
                response -> log.debug("响应已发送：{}", response.getStatusCode()),
                error -> log.error("处理请求时发生错误", error)
            );
    }
    
    /**
     * 将 Netty 的 FullHttpRequest 转换为内部 HttpRequest 模型
     */
    private HttpRequest convertToInternalRequest(FullHttpRequest request, ChannelHandlerContext ctx) {
        // 提取请求信息
        String uri = request.uri();
        String[] parts = uri.split("\\?", 2);
        String path = parts[0];
        String queryString = parts.length > 1 ? parts[1] : "";
        
        // 读取请求体
        byte[] body = new byte[request.content().readableBytes()];
        request.content().readBytes(body);
        
        // 转换请求头
        com.example.server.model.HttpHeaders headers = 
            new com.example.server.model.HttpHeaders();
        request.headers().forEach(entry -> headers.add(entry.getKey(), entry.getValue()));
        
        // 获取客户端地址
        String remoteAddress = ((InetSocketAddress) ctx.channel().remoteAddress())
            .getAddress().getHostAddress();
        
        return HttpRequest.builder()
            .method(request.method().name())
            .uri(uri)
            .path(path)
            .queryString(queryString)
            .headers(headers)
            .body(body)
            .remoteAddress(remoteAddress)
            .build();
    }
    
    /**
     * 写入响应到客户端
     */
    private void writeResponse(ChannelHandlerContext ctx, HttpResponse response) {
        // 创建 Netty 的 FullHttpResponse
        FullHttpResponse httpResponse = new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1,
            HttpResponseStatus.valueOf(response.getStatusCode())
        );
        
        // 设置响应头
        if (response.getHeaders() != null) {
            response.getHeaders().getAll().forEach((key, value) -> 
                httpResponse.headers().set(key, value)
            );
        }
        
        // 设置响应体
        if (response.getBody() != null && response.getBody().length > 0) {
            httpResponse.content().writeBytes(response.getBody());
            httpResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, 
                httpResponse.content().readableBytes());
        } else {
            httpResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0);
        }
        
        // 添加默认头
        httpResponse.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
        
        // 写入并刷新（异步操作）
        ctx.writeAndFlush(httpResponse).addListener((ChannelFutureListener) future -> {
            if (!future.isSuccess()) {
                log.error("写入响应失败", future.cause());
            }
        });
    }
    
    /**
     * 处理错误
     */
    private void handleError(ChannelHandlerContext ctx, Throwable error) {
        log.error("请求处理失败", error);
        
        HttpResponse response = HttpResponse.internalError(
            error.getMessage() != null ? error.getMessage() : "Internal Server Error"
        );
        
        writeResponse(ctx, response);
    }
    
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Channel 异常", cause);
        ctx.close();
    }
}
