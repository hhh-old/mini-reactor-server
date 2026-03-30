package com.example.server;

import com.example.server.model.HttpRequest;
import com.example.server.model.HttpResponse;
import com.example.server.router.BusinessRouter;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

/**
 * 业务路由器测试
 * 
 * 使用 Reactor Test 测试响应式代码
 */
@Slf4j
public class RouterTest {

    public static void main(String[] args) {
        log.info("=== 开始测试业务路由 ===");
        
        BusinessRouter router = new BusinessRouter();
        
        // 测试 1: /hello 端点
        testHelloEndpoint(router);
        
        // 测试 2: /user/{id} 端点
        testUserEndpoint(router);
        
        // 测试 3: /products 端点
        testProductsEndpoint(router);
        
        // 测试 4: 404 端点
        testNotFoundEndpoint(router);
        
        log.info("=== 所有测试完成 ===");
    }

    private static void testHelloEndpoint(BusinessRouter router) {
        log.info("\n测试 1: GET /hello");
        
        HttpRequest request = HttpRequest.builder()
            .method("GET")
            .path("/hello")
            .uri("/hello")
            .build();
        
        Mono<HttpResponse> responseMono = router.route(request);
        
        StepVerifier.create(responseMono)
            .assertNext(response -> {
                log.info("状态码：{}", response.getStatusCode());
                log.info("响应体：{}", new String(response.getBody()));
                
                assert response.getStatusCode() == 200;
                assert response.getBody().length > 0;
            })
            .verifyComplete();
        
        log.info("✓ 测试 1 通过");
    }

    private static void testUserEndpoint(BusinessRouter router) {
        log.info("\n测试 2: GET /user/123");
        
        HttpRequest request = HttpRequest.builder()
            .method("GET")
            .path("/user/123")
            .uri("/user/123")
            .build();
        
        Mono<HttpResponse> responseMono = router.route(request);
        
        StepVerifier.create(responseMono)
            .assertNext(response -> {
                log.info("状态码：{}", response.getStatusCode());
                log.info("响应体：{}", new String(response.getBody()));
                
                assert response.getStatusCode() == 200;
                assert new String(response.getBody()).contains("user_123");
            })
            .verifyComplete();
        
        log.info("✓ 测试 2 通过");
    }

    private static void testProductsEndpoint(BusinessRouter router) {
        log.info("\n测试 3: GET /products");
        
        HttpRequest request = HttpRequest.builder()
            .method("GET")
            .path("/products")
            .uri("/products")
            .build();
        
        Mono<HttpResponse> responseMono = router.route(request);
        
        StepVerifier.create(responseMono)
            .assertNext(response -> {
                log.info("状态码：{}", response.getStatusCode());
                log.info("响应体：{}", new String(response.getBody()));
                
                assert response.getStatusCode() == 200;
            })
            .verifyComplete();
        
        log.info("✓ 测试 3 通过");
    }

    private static void testNotFoundEndpoint(BusinessRouter router) {
        log.info("\n测试 4: GET /notfound (应该返回 404)");
        
        HttpRequest request = HttpRequest.builder()
            .method("GET")
            .path("/notfound")
            .uri("/notfound")
            .build();
        
        Mono<HttpResponse> responseMono = router.route(request);
        
        StepVerifier.create(responseMono)
            .assertNext(response -> {
                log.info("状态码：{}", response.getStatusCode());
                
                assert response.getStatusCode() == 404;
            })
            .verifyComplete();
        
        log.info("✓ 测试 4 通过");
    }
}
