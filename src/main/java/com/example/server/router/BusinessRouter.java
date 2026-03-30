package com.example.server.router;

import com.example.server.model.HttpRequest;
import com.example.server.model.HttpResponse;
import com.example.server.service.BusinessService;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

/**
 * 业务路由器
 * 
 * 负责根据请求路径和方法将请求路由到对应的业务处理器
 * 
 * 设计思路：
 * 1. 维护一个路由表（路径 + 方法 -> 处理函数）
 * 2. 每个处理函数返回 Mono<HttpResponse>，实现非阻塞处理
 * 3. 支持同步和异步业务逻辑
 */
@Slf4j
public class BusinessRouter {

    // 路由表：key = "METHOD:PATH"
    private final Map<String, Function<HttpRequest, Mono<HttpResponse>>> routes = new HashMap<>();
    
    // 业务服务实例
    private final BusinessService businessService = new BusinessService();

    public BusinessRouter() {
        // 注册路由
        registerRoutes();
    }

    /**
     * 注册所有路由
     */
    private void registerRoutes() {
        // ============ 示例端点 1: 简单的同步响应 ============
        register("GET", "/hello", request -> {
            log.info("处理 /hello 请求");
            return Mono.just(HttpResponse.okJson("{\"message\":\"Hello, World!\"}"));
        });

        // ============ 示例端点 2: 使用 Mono 处理业务逻辑 ============
        register("GET", "/user/{id}", request -> {
            // 从路径中提取 ID（简化处理，实际应该解析路径参数）
            String path = request.getPath();
            String userId = path.substring(path.lastIndexOf('/') + 1);
            
            log.info("处理获取用户请求：{}", userId);
            
            // 调用业务服务（返回 Mono）
            return businessService.getUserById(userId)
                .map(user -> HttpResponse.okJson(user.toJson()))
                .defaultIfEmpty(HttpResponse.notFound());
        });

        // ============ 示例端点 3: 访问数据库（R2DBC） ============
        register("GET", "/products", request -> {
            log.info("处理获取产品列表请求");
            
            // 非阻塞数据库查询
            return businessService.getAllProducts()
                .collectList() // Flux -> Mono<List>
                .map(products -> HttpResponse.okJson(productsToJson(products)))
                .onErrorResume(error -> {
                    log.error("查询数据库失败", error);
                    return Mono.just(HttpResponse.internalError("数据库访问失败"));
                });
        });

        // ============ 示例端点 4: 访问外部服务（WebClient） ============
        register("GET", "/external/weather", request -> {
            log.info("处理获取天气信息请求");
            
            // 非阻塞调用外部服务
            return businessService.getWeatherFromExternalService()
                .map(weather -> HttpResponse.okJson(weather))
                .timeout(java.time.Duration.ofSeconds(10))
                .onErrorResume(error -> {
                    log.error("调用外部服务失败", error);
                    return Mono.just(HttpResponse.internalError("外部服务调用失败：" + error.getMessage()));
                });
        });

        // ============ 示例端点 5: 从外部服务获取用户 ============
        register("GET", "/external/user/{id}", request -> {
            String path = request.getPath();
            String userId = path.substring(path.lastIndexOf('/') + 1);
            log.info("处理获取外部用户请求：{}", userId);
            
            return businessService.getUserFromExternal(userId)
                .map(userJson -> HttpResponse.okJson(userJson))
                .timeout(java.time.Duration.ofSeconds(5))
                .onErrorResume(error -> {
                    log.error("获取外部用户失败", error);
                    return Mono.just(HttpResponse.internalError("获取外部用户失败：" + error.getMessage()));
                });
        });

        // ============ 示例端点 6: 原生 Netty 调用天气 ============
        register("GET", "/native/weather", request -> {
            log.info("处理原生 Netty 天气请求");
            
            return businessService.getWeatherFromNativeNetty()
                .map(weather -> HttpResponse.okJson(weather))
                .timeout(java.time.Duration.ofSeconds(10))
                .onErrorResume(error -> {
                    log.error("原生 Netty 调用失败", error);
                    return Mono.just(HttpResponse.internalError("原生 Netty 调用失败：" + error.getMessage()));
                });
        });

        // ============ 示例端点 7: 原生 Netty 调用用户 ============
        register("GET", "/native/user/{id}", request -> {
            String path = request.getPath();
            String userId = path.substring(path.lastIndexOf('/') + 1);
            log.info("处理原生 Netty 用户请求：{}", userId);
            
            return businessService.getUserFromNativeNetty(userId)
                .map(userJson -> HttpResponse.okJson(userJson))
                .timeout(java.time.Duration.ofSeconds(5))
                .onErrorResume(error -> {
                    log.error("原生 Netty 获取用户失败", error);
                    return Mono.just(HttpResponse.internalError("原生 Netty 获取用户失败：" + error.getMessage()));
                });
        });

        // ============ 示例端点 5: 组合多个异步操作 ============
        register("POST", "/order", request -> {
            log.info("处理创建订单请求");
            
            // 模拟复杂的业务流程：
            // 1. 验证用户
            // 2. 检查库存
            // 3. 创建订单
            // 4. 发送通知
            
            return businessService.createOrder(request.getBody())
                .map(order -> HttpResponse.okJson(order.toJson()))
                .onErrorResume(error -> {
                    log.error("创建订单失败", error);
                    return Mono.just(HttpResponse.internalError("订单创建失败：" + error.getMessage()));
                });
        });

        // ============ 示例端点 6: 流式响应（Flux） ============
        register("GET", "/stream", request -> {
            log.info("处理流式请求");
            
            // 返回 Flux，用于服务器推送事件
            // 注意：这里简化为普通响应，实际应该使用 Server-Sent Events
            return Mono.just(HttpResponse.okJson("{\"status\":\"streaming\"}"));
        });
    }

    /**
     * 注册路由
     * 
     * @param method HTTP 方法
     * @param path 路径
     * @param handler 处理函数，接收 HttpRequest，返回 Mono<HttpResponse>
     */
    public void register(String method, String path, Function<HttpRequest, Mono<HttpResponse>> handler) {
        String key = method + ":" + normalizePath(path);
        routes.put(key, handler);
        log.debug("注册路由：{} {}", method, path);
    }

    /**
     * 路由请求
     * 
     * @param request HTTP 请求
     * @return Mono<HttpResponse> 响应
     */
    public Mono<HttpResponse> route(HttpRequest request) {
        String key = request.getMethod() + ":" + normalizePath(request.getPath());
        
        Function<HttpRequest, Mono<HttpResponse>> handler = routes.get(key);
        
        if (handler == null) {
            log.warn("未找到路由：{}", key);
            return Mono.just(HttpResponse.notFound());
        }
        
        try {
            // 调用处理函数
            return handler.apply(request);
        } catch (Exception e) {
            log.error("路由处理异常", e);
            return Mono.just(HttpResponse.internalError(e.getMessage()));
        }
    }

    /**
     * 规范化路径（用于匹配）
     * 例如：/user/123 -> /user/{id}
     */
    private String normalizePath(String path) {
        // 简化实现：直接返回原路径
        // 实际项目应该使用路径参数匹配（如 AntPathMatcher）
        return path;
    }

    /**
     * 将产品列表转换为 JSON（简化实现）
     */
    private String productsToJson(Object products) {
        // 实际项目应该使用 Jackson 等 JSON 库
        return "{\"products\": [], \"count\": 0}";
    }
}
