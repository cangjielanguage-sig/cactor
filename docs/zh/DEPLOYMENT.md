# CActor 部署指南

## 部署概览

CActor v1.3.0 支持多种部署方式，从单机开发环境到大规模生产集群，提供灵活的部署选项和配置策略。

## 部署架构

### 单机部署

适用于开发、测试和小规模生产环境：

```
┌─────────────────────────────────────┐
│           CActor Application        │
├─────────────────────────────────────┤
│  ┌─────────┐ ┌─────────┐ ┌─────────┐ │
│  │ Actor   │ │ Actor   │ │ Actor   │ │
│  │ System  │ │ System  │ │ System  │ │
│  │    A    │ │    B    │ │    C    │ │
│  └─────────┘ └─────────┘ └─────────┘ │
├─────────────────────────────────────┤
│         CActor Runtime              │
├─────────────────────────────────────┤
│         Operating System            │
└─────────────────────────────────────┘
```

### 集群部署

适用于大规模生产环境：

```
┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│   Node 1    │  │   Node 2    │  │   Node 3    │
│             │  │             │  │             │
│ ┌─────────┐ │  │ ┌─────────┐ │  │ ┌─────────┐ │
│ │ Shard   │ │  │ │ Shard   │ │  │ │ Shard   │ │
│ │ Region  │ │  │ │ Region  │ │  │ │ Region  │ │
│ │   A     │ │  │ │   B     │ │  │ │   C     │ │
│ └─────────┘ │  │ └─────────┘ │  │ └─────────┘ │
│             │  │             │  │             │
│ CActor      │  │ CActor      │  │ CActor      │
│ Runtime     │  │ Runtime     │  │ Runtime     │
└─────────────┘  └─────────────┘  └─────────────┘
       │                │                │
       └────────────────┼────────────────┘
                        │
              ┌─────────────────┐
              │ Cluster Manager │
              │ (Coordinator)   │
              └─────────────────┘
```

## 环境配置

### 系统要求

#### 最低要求

- **CPU**: 2核心
- **内存**: 4GB RAM
- **存储**: 10GB 可用空间
- **网络**: 1Gbps
- **操作系统**: Linux/macOS/Windows

#### 推荐配置

- **CPU**: 8核心或更多
- **内存**: 16GB RAM或更多
- **存储**: SSD，50GB+可用空间
- **网络**: 10Gbps
- **操作系统**: Linux (Ubuntu 20.04+, CentOS 8+)

#### 高性能配置

- **CPU**: 16核心或更多
- **内存**: 64GB RAM或更多
- **存储**: NVMe SSD，100GB+
- **网络**: 25Gbps或更高
- **操作系统**: 优化的Linux发行版

### 仓颉语言环境

```bash
# 安装仓颉语言 (1.2.0+)
# 请参考官方文档: https://cangjie-lang.cn/

# 验证安装
cjpm --version
```

## 构建和打包

### 开发构建

```bash
# 克隆项目
git clone https://github.com/your-repo/cactor.git
cd cactor

# 开发构建
cjpm build

# 运行测试
cjpm test
```

### 生产构建

```bash
# 生产优化构建
cjpm build --release

# 验证构建
./target/release/bin/cactor_examples.hello_world_demo
```

### 打包分发

```bash
# 创建分发包
mkdir -p dist/cactor-v1.3.0
cp -r target/release/* dist/cactor-v1.3.0/
cp README.md LICENSE dist/cactor-v1.3.0/

# 创建压缩包
tar -czf cactor-v1.3.0.tar.gz -C dist cactor-v1.3.0
```

## 单机部署

### 基础部署

```bash
# 1. 解压分发包
tar -xzf cactor-v1.3.0.tar.gz
cd cactor-v1.3.0

# 2. 配置环境变量
export CACTOR_HOME=$(pwd)
export PATH=$CACTOR_HOME/bin:$PATH

# 3. 创建配置文件
cat > config/application.conf << EOF
cactor {
  system {
    name = "ProductionSystem"
    threads = 8
  }

  mailbox {
    capacity = 10000
    batch-size = 100
  }

  logging {
    level = "INFO"
    file = "logs/cactor.log"
  }
}
EOF

# 4. 启动应用
./bin/your-application
```

### 服务化部署

创建systemd服务文件：

```bash
# /etc/systemd/system/cactor-app.service
[Unit]
Description=CActor Application
After=network.target

[Service]
Type=simple
User=cactor
Group=cactor
WorkingDirectory=/opt/cactor
ExecStart=/opt/cactor/bin/your-application
Restart=always
RestartSec=10

Environment=CACTOR_HOME=/opt/cactor
Environment=CACTOR_CONFIG=/opt/cactor/config/application.conf

[Install]
WantedBy=multi-user.target
```

启动服务：

```bash
# 启用并启动服务
sudo systemctl enable cactor-app
sudo systemctl start cactor-app

# 检查状态
sudo systemctl status cactor-app
```

## 集群部署

### 集群配置

每个节点的配置文件：

```bash
# config/cluster.conf
cactor {
  cluster {
    enabled = true
    node-id = "node-1"  # 每个节点唯一

    seeds = [
      "node-1:2551",
      "node-2:2551",
      "node-3:2551"
    ]

    sharding {
      enabled = true
      number-of-shards = 100
      coordinator-singleton-path = "/user/coordinator"
    }
  }

  remote {
    enabled = true
    hostname = "192.168.1.10"  # 节点IP
    port = 2551
  }
}
```

### 集群启动

```bash
# 节点1
./bin/your-application --config=config/cluster.conf --node-id=node-1

# 节点2
./bin/your-application --config=config/cluster.conf --node-id=node-2

# 节点3
./bin/your-application --config=config/cluster.conf --node-id=node-3
```

### 集群管理

```bash
# 查看集群状态
curl http://localhost:8080/cluster/status

# 添加节点
curl -X POST http://localhost:8080/cluster/join \
  -d '{"node": "node-4:2551"}'

# 移除节点
curl -X POST http://localhost:8080/cluster/leave \
  -d '{"node": "node-2:2551"}'
```

## 容器化部署

### Dockerfile

```dockerfile
FROM ubuntu:20.04

# 安装依赖
RUN apt-get update && apt-get install -y \
    curl \
    wget \
    && rm -rf /var/lib/apt/lists/*

# 安装仓颉语言
RUN wget https://releases.cangjie-lang.cn/cangjie-1.2.0-linux.tar.gz \
    && tar -xzf cangjie-1.2.0-linux.tar.gz \
    && mv cangjie-1.2.0 /opt/cangjie \
    && ln -s /opt/cangjie/bin/cjpm /usr/local/bin/cjpm

# 复制应用
COPY target/release /opt/cactor
COPY config /opt/cactor/config

# 设置工作目录
WORKDIR /opt/cactor

# 暴露端口
EXPOSE 2551 8080

# 启动命令
CMD ["./bin/your-application"]
```

### Docker Compose

```yaml
# docker-compose.yml
version: '3.8'

services:
  cactor-node-1:
    build: .
    hostname: node-1
    ports:
      - "2551:2551"
      - "8080:8080"
    environment:
      - CACTOR_NODE_ID=node-1
      - CACTOR_CLUSTER_SEEDS=node-1:2551,node-2:2551,node-3:2551
    volumes:
      - ./logs:/opt/cactor/logs
      - ./data:/opt/cactor/data

  cactor-node-2:
    build: .
    hostname: node-2
    ports:
      - "2552:2551"
      - "8081:8080"
    environment:
      - CACTOR_NODE_ID=node-2
      - CACTOR_CLUSTER_SEEDS=node-1:2551,node-2:2551,node-3:2551
    volumes:
      - ./logs:/opt/cactor/logs
      - ./data:/opt/cactor/data

  cactor-node-3:
    build: .
    hostname: node-3
    ports:
      - "2553:2551"
      - "8082:8080"
    environment:
      - CACTOR_NODE_ID=node-3
      - CACTOR_CLUSTER_SEEDS=node-1:2551,node-2:2551,node-3:2551
    volumes:
      - ./logs:/opt/cactor/logs
      - ./data:/opt/cactor/data
```

启动集群：

```bash
# 启动集群
docker-compose up -d

# 查看状态
docker-compose ps

# 查看日志
docker-compose logs -f cactor-node-1
```

## Kubernetes部署

### 部署清单

```yaml
# k8s/deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: cactor-cluster
  labels:
    app: cactor
spec:
  replicas: 3
  selector:
    matchLabels:
      app: cactor
  template:
    metadata:
      labels:
        app: cactor
    spec:
      containers:
      - name: cactor
        image: cactor:v1.3.0
        ports:
        - containerPort: 2551
        - containerPort: 8080
        env:
        - name: CACTOR_CLUSTER_ENABLED
          value: "true"
        - name: CACTOR_CLUSTER_SEEDS
          value: "cactor-service:2551"
        resources:
          requests:
            memory: "2Gi"
            cpu: "1000m"
          limits:
            memory: "4Gi"
            cpu: "2000m"
---
apiVersion: v1
kind: Service
metadata:
  name: cactor-service
spec:
  selector:
    app: cactor
  ports:
  - name: cluster
    port: 2551
    targetPort: 2551
  - name: http
    port: 8080
    targetPort: 8080
  type: ClusterIP
```

部署到Kubernetes：

```bash
# 部署应用
kubectl apply -f k8s/deployment.yaml

# 查看状态
kubectl get pods -l app=cactor
kubectl get services

# 扩缩容
kubectl scale deployment cactor-cluster --replicas=5
```

## 监控和健康检查

### 健康检查端点

```bash
# 应用健康检查
curl http://localhost:8080/health

# 集群状态检查
curl http://localhost:8080/cluster/health

# 性能指标
curl http://localhost:8080/metrics
```

### 监控集成

```yaml
# prometheus配置
scrape_configs:
  - job_name: 'cactor'
    static_configs:
      - targets: ['localhost:8080']
    metrics_path: '/metrics'
    scrape_interval: 15s
```

## 配置管理

### 环境变量

```bash
# 核心配置
export CACTOR_SYSTEM_NAME="ProductionSystem"
export CACTOR_THREADS=8
export CACTOR_LOG_LEVEL="INFO"

# 集群配置
export CACTOR_CLUSTER_ENABLED=true
export CACTOR_NODE_ID="node-1"
export CACTOR_CLUSTER_SEEDS="node-1:2551,node-2:2551"

# 性能配置
export CACTOR_MAILBOX_CAPACITY=10000
export CACTOR_BATCH_SIZE=100
```

### 配置文件模板

```hocon
# config/production.conf
cactor {
  system {
    name = ${CACTOR_SYSTEM_NAME}
    threads = ${CACTOR_THREADS}
  }

  cluster {
    enabled = ${CACTOR_CLUSTER_ENABLED}
    node-id = ${CACTOR_NODE_ID}
    seeds = ${CACTOR_CLUSTER_SEEDS}
  }

  performance {
    mailbox-capacity = ${CACTOR_MAILBOX_CAPACITY}
    batch-size = ${CACTOR_BATCH_SIZE}
  }
}
```

## 生产部署清单

本节只列库里真实存在的配置项，类名与参数名可在源码中核对。

### 1. 脑裂处理（downing）

- 默认策略是 `DowningStrategy.KeepMajority(7s)`：可达性视图稳定 `cluster.stable-after`（默认 7 秒，常量 `DEFAULT_SBR_STABLE_AFTER`）后，少数派一侧的不可达成员被 down，集群收敛。
- 选择建议：多数派可判定的常规集群保持默认 `KeepMajority`；希望按节点顺序保留老节点用 `KeepOldest`；固定规模、需要明确法定人数用 `StaticQuorum`（`cluster.quorum-size`）。
- 配置方式：配置式用 `ClusterSettings.fromConfig(cfg)`，读取 `cluster.downing = keep-majority | keep-oldest | static-quorum`（也接受 `none` / `auto-down`），未配置时取 `keep-majority`；代码式用 `ClusterSettings.withKeepMajority(Duration)` 或 `ClusterSettings.withDowningProvider(provider)`。
- 显式 `DowningStrategy.NoDowning`：不可达成员保持「不可达但 Up」，分片获取/移交与 Singleton 交接会一直等待。以 NoDowning 启动会记一条 WARN，`Cluster.noDowningWarningEmitted()` 可查询该提醒是否发出。除不会分区的静态环境外不要使用。

### 2. 远程鉴权

- 两层，可叠加，默认都不开启：
  - 共享密钥 HMAC 握手：`RemotingSettings.defaults().withSecureCookie(secret)`。
  - TLS 1.3 双向认证：`RemoteTls`（基于 stdx），`RemotingSettings.defaults().withTls(tls)`，在 `start` 之前 `remote.configure(...)`。
- 跨主机部署至少启用其一；两者都关闭时只能依赖网络层隔离。CI 用 `tools/cluster_demo.sh --tls` 验证 TLS。

### 3. MCP / Edge 入口的鉴权与限流

- MCP 鉴权：`McpServer(authGate: Some(gate))` 后，HTTP 入口要求 `Authorization: Bearer <token>`，无票、坏票、过期返回 401，路径或 scope 不符返回 403。请求体上限 `maxBodyBytes`（默认常量 `MCP_DEFAULT_MAX_BODY_BYTES`，4MB），超限 413。未配置 authGate 时 `start` 拒绝绑定非回环地址，除非显式 `allowUnauthenticatedNonLoopback: true`。进程内 `handle(path, body)` 不经过鉴权。
- 限流（可选）：`RateLimiter(RateLimitPolicy(limit, windowMillis))`，可加 `maxKeys` 限制被跟踪的调用方数；传给 `McpServer(rateLimiter: Some(...))` 或 `EdgeRouter(rateLimiter: Some(...))` 后生效，超限返回 429 并带 `Retry-After`（秒）。MCP 已鉴权时按令牌 subject 计数，否则按对端地址。
- Edge：`EdgeRouter(..., auth: Some(gate), rateLimiter: ..., tokenClockSkewToleranceMillis: ...)`；时钟容差默认 0。

### 4. 有界邮箱与全局 Actor 预算

- 全局 Actor 数上限：`ActorSystemSettings.default(name).withMaxActors(n)`（0 = 不限，负值按 0 处理），达到上限时创建抛 `ActorBudgetExceededException`；Prometheus 指标 `cactor_actor_budget_limit` 暴露配置值。
- 内存预算：`ActorSystemSettings.withActorMemoryBudget(bytes)`（0 = 不限）。
- 有界邮箱：`Props.withBoundedMailbox(capacity)`（满时按 `MailboxOverflow.DropNew` 丢弃并计为死信），或 `Props.withBoundedMailbox(capacity, overflow)` 指定 `MailboxOverflow`（如背压阻塞）。类型化用 `TypedProps.withBoundedMailbox(capacity[, overflow])`。
- 默认邮箱类型：`ActorSystemSettings.withDefaultMailbox("unbounded" | "bounded" | "priority")`，Actor 的 Props 未显式指定时使用。

### 5. ThreadPerActor 线程上限

- `DispatcherMode.ThreadPerActor` / `IsolationLevel.ThreadPerTask` 使用专属线程，相关环境变量：
  - `CACTOR_THREAD_PER_ACTOR_MAX`（默认 1024）：专属线程总数上限，超限回退共享池并计数、限速 WARN。
  - `CACTOR_THREAD_PER_ACTOR_IDLE_MS`（默认 10000，0 = 不回收）：槽线程空闲回收阈值；Actor 终止时立即归还槽位，不等该值。
  - `CACTOR_THREAD_PER_ACTOR_FALLBACK_WARN_MS`（默认 5000）：回退告警的限速间隔。
  - `CACTOR_THREAD_PER_ACTOR_THROUGHPUT`（默认 64）：每批处理的消息数。
- 观测：`DispatcherDiagnostics.threadPerActorReleased()` / `threadPerActorFallbacks()`，Prometheus `cactor_thread_per_actor_threads_released_total` / `cactor_thread_per_actor_fallbacks_total`。

### 6. 持久化目录与崩溃恢复

- 事件日志：`FileEventStore(basePath[, fsync!: Bool, maxOpenFiles!: Int64])`，每个持久化标识对应 `<basePath>/<hex(id)>.journal`。`fsync` 默认 true（返回即落盘，断电不丢）；false 只保证进程崩溃不丢。删除的水位写在旁路文件 `<hex>.journal.del`，旧版本忽略它。
- 快照：`FileSnapshotStore(basePath)`。
- 持久化状态：`FileDurableStateStore(basePath, crossProcessLock!: Bool = true)`，`.state` 文件加瞬时 `.state.lock`；跨进程条件写默认开启（锁 ttl 5 秒），多进程共享目录时保持默认。将状态迁移到新节点的接管场景仍建议配合 `FencedDurableStateStore` 与租约（`FileFencingTokenStore`）拦住迟到写入。
- `persistenceIds()` 改为进程内缓存（首次扫目录）；其他进程新增的标识需用新实例才能看到。
- 崩溃恢复：日志从 `deleteTo` 水位之后按序号连续重放；经典 `EventSourcedActor` 与类型化引擎都校验序号缺口，跳号抛 `PersistenceException`。

### 7. 发布前门禁

- 在 workspace 根目录 `source tools/env.sh` 后运行 `tools/ci.sh`（构建、模块分层检查与全部测试）和 `python3 tools/check_module_deps.py`。
- 基准必须在空闲机器上运行：`tools/ci.sh --bench` 或 `tools/bench_gate.sh`；高负载机器的结果不能作为达标依据。
- 修改公开签名后运行 `python3 tools/api_snapshot.py --check` 核对公开面。

## 故障恢复

### 自动重启策略

```bash
# systemd自动重启
Restart=always
RestartSec=10
StartLimitInterval=60
StartLimitBurst=3
```

### 数据备份

```bash
# 备份脚本
#!/bin/bash
BACKUP_DIR="/backup/cactor/$(date +%Y%m%d)"
mkdir -p $BACKUP_DIR

# 备份配置
cp -r /opt/cactor/config $BACKUP_DIR/

# 备份数据
cp -r /opt/cactor/data $BACKUP_DIR/

# 备份日志
cp -r /opt/cactor/logs $BACKUP_DIR/
```

---

**CActor v1.3.0**

*最后更新: 2026年5月6日*

## 生产数据恢复演练（W20 / 计划 §12）

### 演练范围与前置

本演练用真实文件存储（`FileEventStore` 事件日志、`FileSnapshotStore` 快照、`FileCommitStore`
运行事务日志、`FileDurableStateStore` 流、`FileArtifactStore` 制品）与 W07 迁移清单，在**隔离临时目录**
执行；不触碰真实业务数据。演练入口为 `tools/w20_release_acceptance.py`，其中包含可独立复跑的各阶段：

```bash
source tools/env.sh
python3 tools/w20_release_acceptance.py          # 全部阶段（独立进程 + 隔离临时目录）
```

脚本阶段（每步均为独立子进程，退出码 0 为通过）：

1. **发布清单**：`cactor_examples.w20_recovery release-write` 生成 `ReleaseManifest` 文本（产物名/大小/sha256），
   `release-check` 核对一致；篡改清单后必须失败（`RELEASE-PROBLEMS` 非 0）。
2. **生产数据恢复**：`seed A` 写入确定性状态（5 条订单事件、最新快照、agent Run 5 步与费用账本、
   durable stream 5 条、5 个制品对象）→ 拷贝备份 A → `append B` 再写 3 条（1..5 + 6..8）→
   `damage` 模拟灾难（删除快照/运行/流/对象目录，并给事件日志尾部追加 5 字节残缺写入）→
   `verify` 必须失败（明确报错）→ 从备份 A 恢复目录 → `verify` 通过且 `eventDigest` 与 A 逐字一致 →
   重放 `append 6 3` → `verify` 通过且所有状态（事件数/摘要/快照/运行状态/费用等式/流游标/对象）与 B 一致。
3. **升级 / 回滚**：`export` 从 B 导出 W07 迁移清单（含完整 1..N 事件、最新快照与整体 sha256）→
   `import` 到全新隔离目录 → `verify-events` 与 B 的事件数/摘要/快照一致（隔离目标不覆盖旧数据）；
   篡改清单（改一个字节或改 schema 版本）后 `check-manifest` 必须失败。源日志 `deleteTo`/压缩时导出显式拒绝
   （W07 既有语义，见 `docs/zh/MIGRATION.md`）。回滚方式见 `docs/zh/MIGRATION.md`「升级与回滚操作手册」。
4. **兼容矩阵**：`compat` 输出 `cactor.sharding.hash=2`、`cactor.sharding.protocol=2`、
   `cactor.cluster.gossip=2`、`cactor.ddata.protocol=3`；同键同值被接受、任一值不符被拒、
   旧版本缺少兼容信息被拒（来自 `cactor_cluster.membership.joinIncompatibility`）。
5. **容量边界报告**：只在本机执行一次 `typed_spawn_bench` 冒烟并打印主机核数/内存与明确声明
   「不代表 S1–S5」；详细容量边界与已知限制见 `docs/zh/TROUBLESHOOTING.md`。
6. **文档门禁**：核对本文件、`docs/zh/MIGRATION.md`、`docs/zh/TROUBLESHOOTING.md` 的中英文版本存在
   并包含本章节要求的约定（恢复演练、升级/回滚、容量边界与已知限制）。

### 演练通过判据（W20 验收清单）

- [ ] `tools/w20_release_acceptance.py` 全部阶段退出码 0（独立复跑一次结果相同）；
- [ ] 备份恢复后 `eventDigest`、快照序号、费用账本等式、流游标、对象摘要与备份点完全一致；
- [ ] 重放同一批事件后产生**相同版本与相同快照**（naive 重放不重复计入）；
- [ ] 损坏存储/篡改清单被明确拒绝（不是静默跳过或返回旧值）；
- [ ] 升级导入拒绝覆盖非空目标，回滚到备份不丢失已确认历史；
- [ ] 兼容矩阵与容量边界在发布记录中签收（明示未验证的规模级别）。

### 数据保全规则

- 备份必须是**隔离副本**（不同目录/存储），演练与回滚前不得先删原目录再验证；
- 事件日志尾部残缺记录由 `FileEventStore` 启动/读取时截断并记录 WARN；**不要手工编辑日志文件**；
- W07 清单 `importEvents` 要求目标 stream 为空；恢复目标必须是隔离目录，失败时废弃目标目录重新导入；
- 实际生产恢复前先在副本环境演练并记录命令、退出码与 `STATE`/`STATE-EVENTS` 行。

