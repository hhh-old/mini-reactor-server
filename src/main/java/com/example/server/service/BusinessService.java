package com.example.server.service;

import com.example.server.model.User;
import com.example.server.model.Order;
import com.example.server.repository.DatabaseRepository;
import com.example.server.repository.ExternalServiceClient;
import com.example.server.repository.NativeNettyExternalClient;
import com.example.server.scheduler.SchedulerManager;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;

/**
 * 业务服务层
 * 
 * 包含所有业务逻辑处理，使用 Mono/Flux 进行响应式编程
 * 
 * 关键特性：
 * 1. 所有方法返回 Mono 或 Flux，实现非阻塞
 * 2. 使用 SchedulerManager 控制线程切换
 * 3. 组合多个异步操作
 * 4. 集成数据库访问和外部服务调用
 */
@Slf4j
public class BusinessService {

    private final DatabaseRepository databaseRepository = new DatabaseRepository();
    private final ExternalServiceClient externalServiceClient = new ExternalServiceClient();
    // 新增：原生 Netty 客户端
    private final NativeNettyExternalClient nativeNettyClient = new NativeNettyExternalClient();

    /**
     * 根据 ID 获取用户
     * 
     * @param userId 用户 ID
     * @return Mono<User> 用户对象（可能为空）
     */
    public Mono<User> getUserById(String userId) {
        log.debug("获取用户：{}", userId);
        
        // 模拟业务逻辑处理
        return Mono.fromCallable(() -> {
                // 这里可以是复杂的业务计算
                log.debug("在业务线程中处理用户数据：{}", userId);
                return userId;
            })
            .publishOn(SchedulerManager.getBusinessScheduler()) // 切换到业务线程池
            .map(id -> {
                // 构建用户对象
                User user = new User();
                user.setId(id);
                user.setUsername("user_" + id);
                user.setEmail("user_" + id + "@example.com");
                return user;
            })
            .doOnNext(user -> log.info("获取到用户：{}", user.getUsername()));
    }

    /**
     * 获取所有产品
     * 
     * @return Flux<Map> 产品列表
     */
    public Flux<Map<String, Object>> getAllProducts() {
        log.debug("查询所有产品");
        
        // 从数据库非阻塞查询
        return databaseRepository.findAllProducts()
            .publishOn(SchedulerManager.getBusinessScheduler()) // 在业务线程处理
            .doOnNext(product -> log.debug("处理产品：{}", product));
    }

    /**
     * 从外部服务获取天气信息
     * 
     * @return Mono<String> 天气 JSON
     */
    public Mono<String> getWeatherFromExternalService() {
        log.debug("调用外部天气服务");
        
        // 非阻塞 HTTP 调用
        return externalServiceClient.getWeather()
            .publishOn(SchedulerManager.getBusinessScheduler())
            .doOnNext(weather -> log.info("获取天气信息：{}", weather));
    }

    /**
     * 从外部服务获取用户信息（使用 Reactor Netty）
     * 
     * @param userId 用户 ID
     * @return Mono<String> 用户 JSON
     */
    public Mono<String> getUserFromExternal(String userId) {
        log.debug("调用外部用户服务：{}", userId);
        
        return externalServiceClient.getUserFromExternalService(userId)
            .publishOn(SchedulerManager.getBusinessScheduler())
            .doOnNext(userJson -> log.info("获取到外部用户：{}", userJson));
    }

    /**
     * 从外部服务获取天气信息（使用原生 Netty）
     * 
     * @return Mono<String> 天气 JSON
     */
    public Mono<String> getWeatherFromNativeNetty() {
        log.debug("[原生 Netty] 调用外部天气服务");
        
        return nativeNettyClient.getWeather()
            .publishOn(SchedulerManager.getBusinessScheduler())
            .doOnNext(weather -> log.info("[原生 Netty] 获取天气信息：{}", weather));
    }

    /**
     * 从外部服务获取用户信息（使用原生 Netty）
     * 
     * @param userId 用户 ID
     * @return Mono<String> 用户 JSON
     */
    public Mono<String> getUserFromNativeNetty(String userId) {
        log.debug("[原生 Netty] 调用外部用户服务：{}", userId);
        
        return nativeNettyClient.getUser(userId)
            .publishOn(SchedulerManager.getBusinessScheduler())
            .doOnNext(userJson -> log.info("[原生 Netty] 获取到用户：{}", userJson));
    }

    /**
     * 创建订单
     * 
     * 复杂的业务流程示例：
     * 1. 解析请求
     * 2. 验证用户
     * 3. 检查库存
     * 4. 创建订单
     * 5. 发送确认通知
     * 
     * @param requestBody 请求体（JSON）
     * @return Mono<Order> 创建的订单
     */
    public Mono<Order> createOrder(byte[] requestBody) {
        log.debug("开始创建订单流程");
        
        String requestJson = new String(requestBody);
        
        // 使用 Reactor 的 thenCompose 风格的链式调用
        return Mono.just(requestJson)
            .publishOn(SchedulerManager.getBusinessScheduler())
            .flatMap(json -> {
                // 步骤 1: 验证用户（模拟）
                log.info("验证用户...");
                return Mono.delay(Duration.ofMillis(10))
                    .thenReturn("user_123");
            })
            .flatMap(userId -> {
                // 步骤 2: 检查库存（调用外部服务）
                log.info("检查库存...");
                return externalServiceClient.checkStock("product_456")
                    .filter(available -> available)
                    .switchIfEmpty(Mono.error(new RuntimeException("库存不足")));
            })
            .flatMap(available -> {
                // 步骤 3: 保存到数据库
                log.info("创建订单记录...");
                Order order = new Order();
                order.setId("order_" + System.currentTimeMillis());
                order.setUserId("user_123");
                order.setProduct("product_456");
                order.setStatus("CREATED");
                
                return databaseRepository.saveOrder(order)
                    .thenReturn(order);
            })
            .flatMap(order -> {
                // 步骤 4: 发送通知（异步，不阻塞主流程）
                log.info("发送订单确认通知...");
                sendNotificationAsync(order)
                    .subscribe(
                        result -> log.info("通知发送成功"),
                        error -> log.warn("通知发送失败：{}", error.getMessage())
                    );
                return Mono.just(order);
            })
            .doOnSuccess(order -> log.info("订单创建完成：{}", order.getId()))
            .doOnError(error -> log.error("订单创建失败", error));
    }

    /**
     * 异步发送通知
     * 
     * @param order 订单
     * @return Mono<Void>
     */
    private Mono<Void> sendNotificationAsync(Order order) {
        return Mono.fromRunnable(() -> {
            // 模拟发送通知
            log.info("正在发送邮件通知给用户：{}", order.getUserId());
        }).then();
    }

    /**
     * 示例：并行执行多个独立任务
     * 
     * @return Mono<String> 合并结果
     */
    public Mono<String> parallelTasks() {
        log.debug("并行执行多个任务");
        
        Mono<String> task1 = getUserInfo("1");
        Mono<String> task2 = getProductInfo("100");
        Mono<String> task3 = getOrderStatus("500");
        
        // 使用 zip 并行执行
        return Mono.zip(task1, task2, task3)
            .publishOn(SchedulerManager.getBusinessScheduler())
            .map(tuple -> {
                log.info("所有任务完成");
                return "Result: " + tuple.getT1() + ", " + tuple.getT2() + ", " + tuple.getT3();
            });
    }

    // ========== 辅助方法 ==========

    private Mono<String> getUserInfo(String id) {
        return Mono.delay(Duration.ofMillis(100))
            .thenReturn("User:" + id);
    }

    private Mono<String> getProductInfo(String id) {
        return Mono.delay(Duration.ofMillis(150))
            .thenReturn("Product:" + id);
    }

    private Mono<String> getOrderStatus(String id) {
        return Mono.delay(Duration.ofMillis(200))
            .thenReturn("Order:" + id + ":PENDING");
    }
}
