# Mini Reactor Server - 非阻塞响应式服务器学习项目

## 📖 项目简介

这是一个完整的、可运行的**非阻塞响应式服务器**示例项目，用于学习如何构建高性能的网络应用。

### 核心技术栈

- **Netty**: NIO 框架，处理网络 I/O
- **Project Reactor**: 响应式编程库（Mono/Flux）
- **Reactor Netty**: 非阻塞 HTTP 客户端
- **原生 Netty**: 底层 HTTP 客户端实现（教学用途）
- **R2DBC**: 非阻塞数据库访问（接口预留）

### 项目特色

✅ **完全非阻塞**: 从网络 I/O 到业务逻辑，全链路非阻塞  
✅ **双实现对比**: Reactor Netty（高级 API）vs 原生 Netty（底层实现）  
✅ **真实外部调用**: Open-Meteo 天气 API、JSONPlaceholder 用户 API  
✅ **详细文档**: 完整的学习指南和代码注释  
✅ **开箱即用**: 编译即可运行，无需额外配置  

---

## 🚀 快速开始

### 环境要求

- JDK 17+
- Maven 3.6+

### 编译项目

```bash
mvn clean package -DskipTests
```

### 启动服务器

**方式 1: 使用启动脚本**
```bash
start.bat
```

**方式 2: 手动启动**
```bash
java -jar target/mini-reactor-server-1.0.0-SNAPSHOT.jar
```

### 启动成功标志

```
=== 启动 Mini Reactor Server ===
服务器配置：端口=8080, 工作线程数=16, 业务线程数=32
初始化调度器...
正在绑定端口 8080...
服务器启动成功！监听端口：8080
=== 服务器运行中，按 Ctrl+C 停止 ===
```

---

## 🧪 测试 API

### 方式 1: 使用测试脚本

**基础 API 测试**
```bash
test-api.bat
```

**对比测试（Reactor vs Netty）**
```bash
test-native-vs-reactor.bat
```

### 方式 2: 手动测试

#### 本地模拟数据（快速响应）

```bash
# 简单问候
curl http://localhost:8080/hello
# {"message":"Hello, World!"}

# 获取用户（模拟）
curl http://localhost:8080/user/123
# {"id":"123","username":"user_123","email":"user_123@example.com"}

# 获取产品列表（模拟）
curl http://localhost:8080/products
# {"products":[...], "count":3}
```

#### 真实外部服务调用

**Reactor Netty 实现**
```bash
# 获取真实天气
curl http://localhost:8080/external/weather
# {"latitude":39.9042,"longitude":116.4074,"current_weather":{"temperature":25,...}}

# 获取真实用户
curl http://localhost:8080/external/user/1
# {"id":1,"name":"Leanne Graham","username":"Bret",...}
```

**原生 Netty 实现**
```bash
# 获取天气（原生 Netty）
curl http://localhost:8080/native/weather
# 响应同上，但使用底层 Netty 实现

# 获取用户（原生 Netty）
curl http://localhost:8080/native/user/1
# 响应同上
```

---

## 📁 项目结构

```
mini-reactor-server/
├── src/main/java/com/example/server/
│   ├── Application.java              # 主入口
│   ├── bootstrap/                    # 服务器启动
│   │   └── NettyServerBootstrap.java
│   ├── config/                       # 配置类
│   │   └── ServerConfig.java
│   ├── handler/                      # Channel 处理器
│   │   └── HttpRequestHandler.java
│   ├── model/                        # 数据模型
│   │   ├── HttpRequest.java
│   │   ├── HttpResponse.java
│   │   ├── HttpHeaders.java
│   │   ├── User.java
│   │   └── Order.java
│   ├── router/                       # 业务路由
│   │   └── BusinessRouter.java
│   ├── service/                      # 业务服务层
│   │   └── BusinessService.java
│   ├── repository/                   # 数据访问层
│   │   ├── DatabaseRepository.java   # R2DBC（模拟）
│   │   ├── ExternalServiceClient.java # Reactor Netty
│   │   ├── NativeNettyHttpClient.java # 原生 Netty
│   │   └── NativeNettyExternalClient.java
│   └── scheduler/                    # 调度器管理
│       └── SchedulerManager.java
├── src/main/resources/
│   └── logback.xml                   # 日志配置
├── pom.xml                           # Maven 配置
├── start.bat                         # 启动脚本
├── test-api.bat                      # API 测试脚本
└── test-native-vs-reactor.bat        # 对比测试脚本
```

---

## 🏗️ 核心架构

### 请求处理流程

```
Client Request
     ↓
Netty EventLoop (NIO) ← Boss Group 接受连接
     ↓                  Worker Group 处理 I/O
HttpRequestHandler
     ↓
BusinessRouter → Mono<HttpResponse>
     ↓
BusinessService (Mono/Flux)
     ↓
┌────────────┬────────────┬────────────┐
│  Database  │  External  │  Business  │
│  (R2DBC)   │  Service   │   Thread   │
│            │  (HTTP)    │    Pool    │
└────────────┴────────────┴────────────┘
```

### 线程模型

```
Netty I/O 线程 (nioEventLoopGroup-*)
├── 接受连接
├── 读取请求
├── 写入响应
└── 永不阻塞

业务线程池 (business-pool-thread-*)
├── 处理业务逻辑
├── 访问数据库
├── 调用外部服务
└── 可阻塞（等待 I/O）

弹性线程池 (boundedElastic-*)
├── 数据库操作（R2DBC）
├── 外部 HTTP 调用
└── 按需创建线程
```

---

## 💻 核心功能详解

### 1. 两种外部服务调用方式

#### Reactor Netty（高级 API）
```java
// ExternalServiceClient.java
public Mono<String> getWeather() {
    return httpClient.get()
        .uri("https://api.open-meteo.com/v1/forecast?...")
        .responseContent()
        .aggregate()
        .asString();
}
```

**特点：**
- ✅ 简洁优雅
- ✅ 链式调用
- ✅ 内置超时、重试
- ❌ 隐藏底层细节

#### 原生 Netty（底层实现）
```java
// NativeNettyHttpClient.java
Bootstrap bootstrap = new Bootstrap();
bootstrap.group(eventLoopGroup)
         .channel(NioSocketChannel.class)
         .handler(new ChannelInitializer<SocketChannel>() {
             @Override
             protected void initChannel(SocketChannel ch) {
                 ch.pipeline()
                     .addLast(new HttpClientCodec())
                     .addLast(new HttpObjectAggregator(1024 * 1024))
                     .addLast(new SimpleChannelInboundHandler<FullHttpResponse>() {
                         @Override
                         protected void channelRead0(ChannelHandlerContext ctx, FullHttpResponse msg) {
                             // 处理响应
                             callback.onSuccess(responseBody);
                         }
                     });
             }
         });

// 异步连接并发送请求
bootstrap.connect(host, port).addListener(future -> {
    if (future.isSuccess()) {
        // 发送 HTTP 请求
    }
});
```

**特点：**
- ✅ 完全控制
- ✅ 清晰展示原理
- ✅ 理解 Reactor Netty 内部
- ❌ 代码复杂

### 2. 回调转 Mono 的关键实现

```java
// 这就是 Reactor Netty 的核心秘密！
public Mono<String> getMono(String url) {
    Sinks.One<String> sink = Sinks.one();
    
    // 使用回调方式发起请求
    get(url, new HttpResponseCallback() {
        @Override
        public void onSuccess(String responseBody) {
            sink.tryEmitValue(responseBody); // 回调 → Mono
        }
        
        @Override
        public void onError(Throwable error) {
            sink.tryEmitError(error); // 错误 → Mono
        }
    });
    
    return sink.asMono(); // 返回 Mono
}
```

**Reactor Netty 内部也是这么做的！**

---

## 🎯 学习要点

### 重点概念

#### 1. 为什么需要非阻塞？

**传统阻塞方式：**
```java
// 每个请求一个线程
public void handleRequest() {
    String data = database.query();  // 阻塞！
    String external = httpClient.get(); // 阻塞！
    return process(data, external);
}
```
- 1000 并发 = 1000 线程
- 内存占用：~1GB
- 大量上下文切换

**非阻塞方式：**
```java
// 少量线程处理大量并发
public Mono<Response> handleRequest() {
    return database.queryAsync()
        .flatMap(data -> httpClient.getAsync());
}
```
- 1000 并发 = 20-50 线程
- 内存占用：~50MB
- 极少上下文切换

#### 2. Mono 和 Flux

- **Mono**: 返回 0-1 个结果（如查询单个用户）
- **Flux**: 返回 0-N 个结果（如查询多个产品）

#### 3. 调度器（Scheduler）

- `Schedulers.boundedElastic()`: I/O 密集型
- `Schedulers.parallel()`: CPU 密集型
- `getBusinessScheduler()`: 自定义业务线程池

#### 4. publishOn() vs subscribeOn()

```java
mono
    .subscribeOn(Schedulers.boundedElastic()) // 影响订阅
    .map(x -> x * 2)
    .publishOn(Schedulers.parallel())         // 影响后续操作
    .doOnNext(System.out::println);
```

---

## 🔍 对比分析

### Reactor Netty vs 原生 Netty

| 维度 | Reactor Netty | 原生 Netty |
|------|---------------|------------|
| **API 级别** | 高级 | 底层 |
| **代码量** | ~10 行 | ~100 行 |
| **学习曲线** | 平缓 | 陡峭 |
| **控制力** | 中等 | 完全控制 |
| **性能** | 优秀 | 优秀 |
| **适用场景** | 生产开发 | 学习原理 |

### 执行流程对比

**Reactor Netty:**
```
httpClient.get().uri().responseContent()
    ↓
立即返回 Mono（不阻塞）
    ↓
订阅后在 I/O 线程发起请求
    ↓
响应后在业务线程处理
```

**原生 Netty:**
```
Bootstrap.connect().addListener()
    ↓
ChannelFuture 立即返回
    ↓
监听器处理连接成功
    ↓
Handler 接收响应回调
```

---

## 📊 性能优势

### 资源使用对比

| 指标 | 阻塞服务器 | 非阻塞服务器 |
|------|------------|--------------|
| 并发连接 | 1,000 | 10,000+ |
| 线程数 | 1,000 | 50 |
| 内存占用 | ~1GB | ~50MB |
| 吞吐量 | ~1,000 req/s | ~10,000+ req/s |

### 提升倍数

- **并发能力**: 10x+
- **资源效率**: 20x+
- **吞吐量**: 10x+

---

## ⚠️ 注意事项

### 1. R2DBC 依赖

当前 R2DBC 相关依赖已注释（Maven 仓库问题）。如需使用真实数据库：

1. 在 `pom.xml` 中取消注释
2. 配置正确的数据库连接
3. 使用真实的 R2DBC 代码

### 2. 网络依赖

外部服务调用需要互联网连接：
- Open-Meteo: 天气 API
- JSONPlaceholder: 用户 API

### 3. 学习用途

这是学习示例，生产环境需要：
- ✅ 添加断路器
- ✅ 实现重试机制
- ✅ 配置连接池
- ✅ 监控和告警

---

## 🎓 推荐学习路径

### 第 1 天：认识项目（2 小时）

1. 阅读本 README
2. 启动服务器
3. 测试 API
4. 观察日志

### 第 2 天：理解架构（3 小时）

1. 查看项目结构
2. 跟踪请求处理流程
3. 理解线程模型
4. 对比两种实现

### 第 3 天：深入学习（4 小时）

1. 阅读源代码
2. 理解 Mono/Flux
3. 掌握线程切换
4. 修改代码实验

### 第 4 天及以后：实践提升

1. 添加新端点
2. 集成真实数据库
3. 实现缓存机制
4. 性能测试

---

## 🛠️ 扩展建议

### 短期（1-2 周）

- [ ] 集成 PostgreSQL
- [ ] 添加 Redis 缓存
- [ ] 实现用户认证
- [ ] 添加单元测试

### 中期（1 个月）

- [ ] 集成 Spring WebFlux
- [ ] 添加 Swagger 文档
- [ ] 实现断路器模式
- [ ] 添加指标收集

### 长期（3 个月+）

- [ ] 微服务化改造
- [ ] 容器化部署（Docker）
- [ ] Kubernetes 编排
- [ ] CI/CD 流水线

---

## 📖 参考资源

### 官方文档

- [Netty 官方文档](https://netty.io/)
- [Project Reactor 文档](https://projectreactor.io/docs)
- [R2DBC 规范](https://r2dbc.io/)

### 学习资源

- [Reactive Manifesto](https://www.reactivemanifesto.org/)
- [Spring WebFlux 文档](https://docs.spring.io/spring-framework/docs/current/reference/html/web-reactive.html)

### 书籍推荐

- 《Reactive Programming with Reactor》
- 《Netty in Action》

---

## 🎉 总结

### 你将获得

✅ **理论知识**
- 非阻塞 I/O 原理
- 响应式编程思想
- Reactor 模式理解

✅ **实践技能**
- Netty 开发能力
- Mono/Flux 使用
- 异步编程技巧

✅ **深度理解**
- Reactor Netty 原理
- 线程模型设计
- 高性能系统架构

### 核心价值

**不仅会用 API，更懂底层原理！**

---

**开始你的非阻塞响应式编程之旅吧！** 🚀

*项目版本：1.0.0-SNAPSHOT*  
*最后更新：2026-03-21*
