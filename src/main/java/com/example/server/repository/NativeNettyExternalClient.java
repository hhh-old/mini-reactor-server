package com.example.server.repository;

import com.example.server.config.ServerConfig;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * 使用原生 Netty 实现的外部服务客户端
 * 
 * 这个类展示了如何用原生 Netty 的回调方式调用外部服务，
 * 然后将其转换为 Reactor 的 Mono，让你理解 Reactor Netty 的底层原理。
 * 
 * 对比 ExternalServiceClient（使用 Reactor Netty）：
 * - ExternalServiceClient: httpClient.get().uri(...).responseContent()... (高级 API)
 * - NativeNettyExternalClient: bootstrap.connect().addListener(...) -> Mono (底层实现)
 */
@Slf4j
public class NativeNettyExternalClient {

    private final NativeNettyHttpClient nativeClient;
    private final String baseUrl;

    public NativeNettyExternalClient() {
        ServerConfig config = new ServerConfig();
        this.baseUrl = config.getExternalServiceUrl();
        this.nativeClient = new NativeNettyHttpClient();
        
        log.info("原生 Netty 外部服务客户端初始化完成");
    }

    /**
     * 获取天气信息（使用原生 Netty）
     * 
     * @return Mono<String> 天气 JSON
     */
    public Mono<String> getWeather() {
        log.debug("[原生 Netty] 请求天气信息");
        
        // 使用 Open-Meteo API
        String url = "https://api.open-meteo.com/v1/forecast?latitude=39.9042&longitude=116.4074&current_weather=true";
        
        return nativeClient.getMono(url)
            .doOnNext(weather -> log.info("[原生 Netty] 获取天气：{}", weather))
            .onErrorResume(error -> {
                log.error("[原生 Netty] 获取天气失败", error);
                return Mono.just("{\"error\":\"Weather service unavailable via Native Netty\"}");
            });
    }

    /**
     * 获取用户信息（使用原生 Netty）
     * 
     * @param userId 用户 ID
     * @return Mono<String> 用户 JSON
     */
    public Mono<String> getUser(String userId) {
        log.debug("[原生 Netty] 获取用户：{}", userId);
        
        String url = "https://jsonplaceholder.typicode.com/users/" + userId;
        
        return nativeClient.getMono(url)
            .doOnNext(userJson -> log.info("[原生 Netty] 获取到用户：{}", userJson))
            .onErrorResume(error -> {
                log.error("[原生 Netty] 获取用户失败", error);
                return Mono.just("{\"error\":\"User service unavailable via Native Netty\"}");
            });
    }

    /**
     * POST 请求（使用原生 Netty）
     * 
     * @param endpoint 端点
     * @param requestBody 请求体
     * @return Mono<String> 响应
     */
    public Mono<String> post(String endpoint, String requestBody) {
        log.debug("[原生 Netty] POST 请求：{}, 数据：{}", endpoint, requestBody);
        
        String url = "https://jsonplaceholder.typicode.com" + endpoint;
        
        return nativeClient.postMono(url, requestBody)
            .doOnNext(response -> log.info("[原生 Netty] POST 响应：{}", response))
            .onErrorResume(error -> {
                log.error("[原生 Netty] POST 请求失败", error);
                return Mono.just("{\"status\":\"error\",\"message\":\"POST failed via Native Netty\"}");
            });
    }

    /**
     * 关闭客户端
     */
    public void close() {
        nativeClient.close();
    }
}
