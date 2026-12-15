/*
 * CActor Bootstrap - 目录适配器注册表（计划 §5 三种拓扑 / §13.1 第 4 行）。
 *
 * 计划要求："未安装所选适配器"必须在**装配前**失败并指出配置路径。
 * 所以目录不是硬编码的 etcd/DHT，而是像 LinkProvider 一样由注册表提供：
 * 装配时按 `topology.directory` 的名字查 provider，查不到就报出已注册的名字。
 *
 * 内置实现：
 *   - `memory`：进程内目录（单节点测试与本地开发用，附带真实 TCP 目录服务）；
 *   - `dht` / `etcd`：**不内置**——需要覆盖层 DHT 或外部 etcd；
 *     选它们而应用未注册 provider 会在装配时明确失败并列出已注册名称。
 */
package cactor_bootstrap

import std.collection.*
import cactor_cluster.federation.{FederationDirectory, FederationMode, DirectorySettings, DomainSummary,
    FederationService, RealmId, RegionId, DomainId, PartitionRange}
import cactor_foundation.network.{NetworkAddress}

/** 目录适配器：把"目录"这件事交给具体实现 */
public interface DirectoryProvider {
    func name(): String

    /** 该适配器支持的拓扑（装配时校验模式与适配器是否匹配） */
    func supports(mode: TopologyMode): Bool

    /**
     * 创建目录（**不启动**）：返回目录与可选的启动/停止句柄。
     * 监听与线程只在 Assembly.start 里产生。
     */
    func create(mode: TopologyMode, region: Option<String>, domain: Option<String>,
        settings: DirectorySettings): DirectoryHandle
}

/** 目录句柄：目录本体 + 可选的启停 */
public class DirectoryHandle {
    public let directory: FederationDirectory
    /** 目录服务（可联网提供 RESOLVE / REGISTER）；无网络目录时为 None */
    public let service: Option<FederationService>
    private let starter: Option<() -> Unit>
    private let stopper: Option<() -> Unit>

    public init(directory: FederationDirectory, service: Option<FederationService>,
        starter: Option<() -> Unit>, stopper: Option<() -> Unit>) {
        this.directory = directory
        this.service = service
        this.starter = starter
        this.stopper = stopper
    }

    /** 启动（可重入） */
    public func start(): Unit {
        if (let Some(s) <- starter) {
            s()
        }
    }

    /** 停止（可重入） */
    public func stop(): Unit {
        if (let Some(s) <- stopper) {
            s()
        }
    }
}

/** 目录适配器注册表 */
public class DirectoryRegistry {
    private let providers = HashMap<String, DirectoryProvider>()

    public init() {}

    public func register(provider: DirectoryProvider): DirectoryRegistry {
        providers[provider.name()] = provider
        this
    }

    public func directory(name: String): Option<DirectoryProvider> {
        providers.get(name)
    }

    public func directoryNames(): Array<String> {
        providers.keys().toArray()
    }
}

/**
 * 进程内目录：三种拓扑都能用（单节点测试与本地开发）。
 *
 * 目录**只有摘要**，不存域内的 Peer / Actor / 指标（计划 §6.1）。
 */
class MemoryDirectoryProvider <: DirectoryProvider {
    public func name(): String {
        "memory"
    }

    public func supports(mode: TopologyMode): Bool {
        match (mode) {
            case TopologyMode.Local => false
            case _ => true
        }
    }

    public func create(mode: TopologyMode, region: Option<String>, domain: Option<String>,
        settings: DirectorySettings): DirectoryHandle {
        let federationMode = match (mode) {
            case TopologyMode.Managed => FederationMode.Managed
            case TopologyMode.Mesh => FederationMode.Mesh
            case TopologyMode.Federated => FederationMode.Federated
            case TopologyMode.Local => FederationMode.Mesh
        }
        let dir = FederationDirectory(federationMode, settings: settings)
        // 目录服务提供真实 TCP 的 REGISTER / RESOLVE / DELTA
        let service = FederationService(dir)
        let address = NetworkAddress("127.0.0.1", 0)
        DirectoryHandle(dir, Some(service),
            Some({ => service.start(address) }),
            Some({ => service.stop() }))
    }
}

/** 内置目录适配器：目前只有 memory；etcd / dht 由应用自行注册 */
public func builtinDirectoryProviders(): DirectoryRegistry {
    DirectoryRegistry().register(MemoryDirectoryProvider())
}
