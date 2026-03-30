package com.example.server.repository;

import com.example.server.config.ServerConfig;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;

/**
 * 外部服务客户端 - 使用 Reactor Netty HttpClient 实现非阻塞 HTTP 调用
 * 
 * 用于访问外部 REST API、微服务等
 * 
 * 关键特性：
 * 1. 完全非阻塞的 HTTP 客户端
 * 2. 基于 Netty NIO
 * 3. 响应式编程模型
 * 4. 支持连接池、超时、重试等
 * 
 * @see HttpClient
 */
@Slf4j
public class ExternalServiceClient {

    private final HttpClient httpClient;
    private final String baseUrl;

    public ExternalServiceClient() {
        ServerConfig config = new ServerConfig();
        this.baseUrl = config.getExternalServiceUrl();
        
        // 配置 HttpClient
        this.httpClient = HttpClient.create()
            .responseTimeout(Duration.ofMillis(config.getHttpReadTimeout()))
            .doOnConnected(conn -> log.debug("连接到外部服务：{}", baseUrl));
        
        log.info("外部服务客户端初始化完成：{}", baseUrl);
    }

    /**
     * 获取天气信息
     * 
     * @return Mono<String> 天气 JSON 响应
     */
    public Mono<String> getWeather() {
        log.debug("请求天气信息");
        
        // 真实调用：使用 Open-Meteo 免费天气 API（不需要 API Key）
        return httpClient.get()
            .uri("https://api.open-meteo.com/v1/forecast?latitude=39.9042&longitude=116.4074&current_weather=true")
            .responseContent()
            .aggregate()
            .asString()
            .doOnNext(weather -> log.info("获取天气：{}", weather))
            .onErrorResume(error -> {
                log.error("获取天气失败", error);
                return Mono.just("{\"error\":\"Weather service unavailable\",\"message\":\"" + error.getMessage() + "\"}");
            });
    }

    /**
     * 检查库存
     * 
     * @param productId 产品 ID
     * @return Mono<Boolean> 是否有库存
     */
    public Mono<Boolean> checkStock(String productId) {
        log.debug("检查产品库存：{}", productId);
        
        // 真实调用：使用 JSONPlaceholder 模拟 REST API
        // 实际项目中应该调用真实的库存服务
        return httpClient.get()
            .uri("https://jsonplaceholder.typicode.com/posts/" + productId)
            .responseContent()
            .aggregate()
            .asString()
            .map(response -> {
                // 如果成功返回响应（表示商品存在）
                boolean exists = response != null && response.contains("id");
                log.info("产品 {} 库存状态：{}", productId, exists);
                return exists;
            })
            .onErrorReturn(false);
    }

    /**
     * 调用外部用户服务
     * 
     * @param userId 用户 ID
     * @return Mono<String> 用户信息 JSON
     */
    public Mono<String> getUserFromExternalService(String userId) {
        log.debug("从外部服务获取用户：{}", userId);
        
        // 真实调用：使用 JSONPlaceholder 获取用户信息
        return httpClient.get()
            .uri("https://jsonplaceholder.typicode.com/users/" + userId)
            .responseContent()
            .aggregate()
            .asString()
            .doOnNext(userJson -> log.info("获取到外部用户：{}", userJson));
    }

    /**
     * POST 请求到外部服务
     * 
     * @param endpoint 端点
     * @param requestBody 请求体
     * @return Mono<String> 响应
     */
    public Mono<String> postToExternalService(String endpoint, String requestBody) {
        log.debug("POST 到外部服务：{}, 请求：{}", endpoint, requestBody);
        
        // 真实调用：使用 JSONPlaceholder 测试 POST 请求
        return httpClient.post()
            .uri("https://jsonplaceholder.typicode.com" + endpoint)
            .send((req, outbound) -> outbound.sendString(Mono.just(requestBody)))
            .responseContent()
            .aggregate()
            .asString()
            .doOnNext(response -> log.info("外部服务响应：{}", response));
    }
}
