package com.example.server.repository;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.Map;

/**
 * 数据库仓库 - 模拟实现
 * 
 * 注意：真实的 R2DBC 实现已被注释
 * 如需使用真实数据库，请：
 * 1. 在 pom.xml 中取消 R2DBC 依赖的注释
 * 2. 配置数据库连接
 * 3. 使用真实的 R2DBC 代码替换模拟实现
 */
@Slf4j
public class DatabaseRepository {

    // 注意：真实的 R2DBC 实现已注释
    // private final ConnectionFactory connectionFactory;

    public DatabaseRepository() {
        // 初始化 R2DBC 连接工厂
        /*
        ServerConfig config = new ServerConfig();
        try {
            this.connectionFactory = ConnectionFactories.get(config.getDatabaseUrl());
            log.info("R2DBC 连接工厂初始化成功");
        } catch (Exception e) {
            log.warn("R2DBC 连接失败，使用模拟数据：{}", e.getMessage());
            this.connectionFactory = null;
        }
        */
        log.info("数据库仓库初始化完成（使用模拟数据）");
    }

    /**
     * 查询所有产品
     * 
     * @return Flux<Map> 产品列表
     */
    public Flux<Map<String, Object>> findAllProducts() {
        // 返回模拟数据
        // 真实实现应该使用 R2DBC
        return getMockProducts();
    }

    /**
     * 保存订单
     * 
     * @param order 订单对象（简化处理）
     * @return Mono<Void>
     */
    public Mono<Void> saveOrder(Object order) {
        // 模拟保存
        log.info("模拟保存订单");
        return Mono.empty();
    }

    /**
     * 根据 ID 查询用户
     */
    public Mono<Map<String, Object>> findUserById(String userId) {
        return getMockUser(userId);
    }

    // ========== 模拟数据（用于演示） ==========

    private Flux<Map<String, Object>> getMockProducts() {
        return Flux.just(
            createProduct("1", "iPhone 15", 999.99, 100),
            createProduct("2", "MacBook Pro", 2499.99, 50),
            createProduct("3", "AirPods Pro", 249.99, 200)
        );
    }

    private Map<String, Object> createProduct(String id, String name, double price, int stock) {
        Map<String, Object> product = new HashMap<>();
        product.put("id", id);
        product.put("name", name);
        product.put("price", price);
        product.put("stock", stock);
        return product;
    }

    private Mono<Map<String, Object>> getMockUser(String userId) {
        Map<String, Object> user = new HashMap<>();
        user.put("id", userId);
        user.put("username", "user_" + userId);
        user.put("email", "user_" + userId + "@example.com");
        return Mono.just(user);
    }
}
