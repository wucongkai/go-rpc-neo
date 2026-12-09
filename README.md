# go-rpc-neo

`go-rpc-neo` 是一个基于 Go 语言实现的高性能轻量级 RPC 框架，围绕自定义二进制线协议、长连接多路复用、服务注册发现、超时时间轮、限流熔断、连接级背压与四阶段优雅下线等核心能力构建。

## 核心特性

- **17 字节大端定长二进制协议头**：内置 `ReadFrame` 精确处理 TCP 粘包与半包，默认 8 MiB 单帧消息体上限，协议头校验魔数、版本、编码类型、消息类型与帧长度。
- **V1 + V2 双协议链路共存**：
  - **V1 多编码协商链路**：支持 `msgpack` / `json` / `gob` / `cbor` 四种 SPI 可扩展序列化器，支持注册中心能力预筛选、`NEGOTIATE/NEGOTIATE_ACK` 建连二进制握手、无元数据旧节点滚动升级兼容，以及结构体反射与函数式双模式服务注册。
  - **V2 Protobuf 跨语言链路**：基于语言无关的 Protobuf Envelope（`version=2, codec=4, schemaVersion="1"`），不依赖语言特定类型反射，便于异构语言客户端与服务端互通。
- **单连接高并发多路复用 + 批量帧写出**：按目标实例或能力签名复用 TCP 长连接，通过 `requestId -> chan` 关联并发乱序响应，写协程自动合并相邻帧显著摊薄系统调用开销。
- **连接级高低水位背压（`pkg/backpressure`）**：客户端写队列达到高水位时在发包前快速失败（不分配 `requestId` 与超时任务），服务端达到高水位时暂停该连接读取并在写队列降至低水位后自动恢复。
- **单协程哈希时间轮（`pkg/timer`）**：默认 512 槽、50 ms Tick，统一管理 V1 请求、V1 握手与 V2 请求超时，`CompareAndDelete` 消除响应与超时竞态，支持 O(1) 零残留批量取消。
- **完整双端治理责任链（`pkg/filter`）**：
  - 消费端：`Logging -> ClientRateLimit -> Deadline -> ProtocolCompatibility -> LoadBalancer/Reselect -> CircuitBreaker -> IdempotentRetry`
  - 提供端：`Logging -> Deadline -> ServerRateLimit -> ServiceInvocation`
  - 限流、背压、协商失败、服务端 `SERVER_DRAINING` 与 Deadline 超时不计入实例熔断失败率，遇到不可用节点自动剔除并重新选址；仅显式标记 `proxy.WithIdempotent()` 的请求允许进入重试链。
- **多注册中心支持（`pkg/registry`）**：完整实现 **Etcd v3**（30s Lease + 10s 心跳续期 + 前缀 Watch）、**Nacos 2.x**（临时实例自动保活 + 能力元数据 + Subscribe 变更订阅）及 **Local 内存注册中心**，配套按 `serviceKey` 隔离的本地发现缓存。
- **四阶段优雅下线（`pkg/lifecycle`）**：摘流（停配置监听 + 同步注销注册中心实例）→ 冷静期 → 排空（旧连接新请求返回 `SERVER_DRAINING` 引导客户端无损切换健康实例，等待在途请求响应写出归零）→ 关闭端口、长连接与注册中心资源。
- **配置热更新原子快照（`pkg/config`）**：支持 `.properties`（`rpc.*` 前缀）与 `.json` 配置文件监听，请求热路径仅做无锁 `atomic.Pointer` 快照读取。

## 性能摘要

以下数据来自 Apple M4（10 核）、Go 1.26 单机 TCP 回环基准测试（128 B 字符串 Echo，单条 TCP 长连接多路复用，预热 1 s、测量 3 s）：

| 协议 / 编码 | 并发度 | QPS | P50 (ms) | P99 (ms) | 失败数 |
|---|---:|---:|---:|---:|---:|
| V2 Protobuf | 1 | 34,582 | 0.028 | 0.051 | 0 |
| V2 Protobuf | 16 | 175,558 | 0.082 | 0.265 | 0 |
| V2 Protobuf | 32 | 227,201 | 0.121 | 0.433 | 0 |
| V2 Protobuf | 64 | 325,533 | 0.172 | 0.640 | 0 |
| V1 msgpack | 32 | 258,568 | 0.113 | 0.334 | 0 |
| V1 cbor | 32 | 258,643 | 0.112 | 0.346 | 0 |
| V1 json | 32 | 234,471 | 0.126 | 0.352 | 0 |
| V1 gob | 32 | 81,280 | 0.318 | 1.011 | 0 |

- 200,000 个长超时时间轮任务批量取消耗时 **15.354 ms**，残留任务数 **0**。
- 10,000 次发往包含 draining 实例集群的并发请求全部成功完成，耗时 **85.2 ms**，业务失败数 **0**。

## 目录结构

```text
go-rpc-neo/
├── proto/                      # V2 通用信封与示例业务 Protobuf IDL
├── pkg/
│   ├── backpressure/           # 连接级写队列高低水位背压控制器
│   ├── bootstrap/              # Provider / Consumer 一站式引导与配置热加载
│   ├── circuitbreaker/         # 滑动窗口实例级熔断器
│   ├── config/                 # 配置加载、atomic.Pointer 不可变快照与文件热监听
│   ├── errs/                   # 治理错误体系与异常语义分类器
│   ├── filter/                 # 消费端与提供端责任链
│   ├── lifecycle/              # 在途请求追踪器与四阶段优雅下线管理器
│   ├── loadbalance/            # RoundRobin / Random / ConsistentHash 负载均衡
│   ├── model/                  # ServiceMetaInfo / V1 RpcRequest & RpcResponse
│   ├── protocol/               # 17B 协议编解码、V1 握手协商、V2 Protobuf 支持与生成代码
│   ├── proxy/                  # 高层 V1 / V2 消费端代理（支持 CallOption 与容错策略）
│   ├── ratelimit/              # 无后台线程惰性令牌桶限流器
│   ├── registry/               # Etcd / Nacos / Local 注册中心与按 key 隔离缓存
│   ├── retry/                  # NoRetry / FixedIntervalRetry（幂等 + Deadline 约束）
│   ├── serializer/             # Msgpack / JSON / Gob / CBOR 序列化器
│   ├── spi/                    # 双层（builtin + custom）并发安全 SPI 注册表
│   ├── timer/                  # 512 槽 50ms 哈希时间轮
│   ├── tolerant/               # FailFast / FailSafe / FailOver / FailBack 容错策略
│   └── transport/              # TCP 服务端、V1/V2 多路复用客户端与批量写协程
├── examples/                   # 直连 V2、完整 V1+V2（Etcd/Nacos）示例及配置模板
└── benchmark/                  # Go Benchmark 与单机回环压测报告套件
```

## 快速开始

### 1. 无注册中心直连验证

终端 1 启动 V2 Protobuf 提供者：

```bash
go run ./examples/direct-v2-provider -port 8087
```

终端 2 启动 V2 Protobuf 消费者：

```bash
go run ./examples/direct-v2-consumer -host 127.0.0.1 -port 8087 -name go-client
```

### 2. 启用 Nacos 或 Etcd 完整 V1+V2 示例

```bash
# Nacos 示例
go run ./examples/full-provider -registry nacos -registry-addr 127.0.0.1:8848 -port 8087
go run ./examples/full-consumer -registry nacos -registry-addr 127.0.0.1:8848

# Etcd 示例
go run ./examples/full-provider -registry etcd -registry-addr http://127.0.0.1:2379 -port 8087
go run ./examples/full-consumer -registry etcd -registry-addr http://127.0.0.1:2379
```

也可通过 `-config examples/config/application.properties` 指定配置文件并自动开启热更新监听。

### 3. 测试、竞态检测与压测

```bash
# 运行全部单元测试与集成测试（含 -race 并发竞态检测）
go test -race ./...

# 运行完整单机回环压测报告（V2 Protobuf / V1 四编码 / 20 万时间轮 / 1 万次优雅下线换址）
RPC_BENCH=1 go test -v ./benchmark -run TestLoopbackBenchmarkReport

# 运行标准 Go Benchmark
go test -bench=. -benchmem ./benchmark

# 运行真实 Etcd / Nacos 集成测试（需本地启动对应服务）
RPC_ETCD_IT=1 go test -v ./pkg/registry -run TestEtcdIntegration
RPC_NACOS_IT=1 go test -v ./pkg/registry -run TestNacosIntegration
```
