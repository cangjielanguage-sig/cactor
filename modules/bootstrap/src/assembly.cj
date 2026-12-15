/* CActor Bootstrap - 装配与生命周期。
 *
 * Created → Starting → Ready → Draining → Closed。装配阶段只做校验、provider 查找和证书加载；
 * 监听和线程只在 start 里产生。start 失败按逆序释放，close 可重复调用。
 *
 * W12 起 managed / mesh / federated 三种拓扑**可装配**：
 *   - managed：权威目录（多副本共识由目录适配器负责）+ 单写租约；
 *   - mesh：无权威目录，最终一致；
 *   - federated：区域目录管信任与域归属，域内自治。
 * 三者共用同一个应用二进制，只靠配置区分（计划 §5 "集成测试用相同应用二进制启动三种配置"）。
 */
package cactor_bootstrap

import std.sync.*
import std.sort.*
import cactor.api.{CActorSystem, CActorSystemFactory}
import cactor_foundation.network.{NetworkAddress, TransportSecurity}
import cactor_remote.{SimpleRemoteManager, RemoteTls}
import cactor_cluster.federation.{DirectorySettings}

public enum LifecycleState <: ToString {
    | Created
    | Starting
    | Ready
    | Draining
    | Closed

    public func toString(): String {
        match (this) {
            case Created => "Created"
            case Starting => "Starting"
            case Ready => "Ready"
            case Draining => "Draining"
            case Closed => "Closed"
        }
    }
}

public class UnsupportedModeException <: Exception {
    public let mode: TopologyMode
    public let plannedWorkPackage: String

    public init(mode: TopologyMode, plannedWorkPackage: String) {
        super("${mode} 模式尚未实现（计划 ${plannedWorkPackage}）：当前只支持 local")
        this.mode = mode
        this.plannedWorkPackage = plannedWorkPackage
    }
}

/** 一次装配的结果。system 与 manager 由本对象独占，关闭后不可复用。 */
public class Assembly {
    private let configValue: CactorConfig
    private let systemValue: CActorSystem
    private var managerValue: Option<SimpleRemoteManager>
    private let directoryValue: Option<DirectoryHandle>
    private let mutex = Mutex()
    private var stateValue = LifecycleState.Created

    init(config: CactorConfig, system: CActorSystem, manager: Option<SimpleRemoteManager>,
        directory: Option<DirectoryHandle>) {
        this.configValue = config
        this.systemValue = system
        this.managerValue = manager
        this.directoryValue = directory
    }

    /** 目录句柄（非 local 模式才有） */
    public func directory(): Option<DirectoryHandle> {
        synchronized(mutex) { directoryValue }
    }

    public func config(): CactorConfig { configValue }

    public func state(): LifecycleState {
        synchronized(mutex) { stateValue }
    }

    public func actorSystem(): CActorSystem {
        synchronized(mutex) {
            if (isClosed(stateValue)) {
                throw IllegalStateException("装配已关闭，ActorSystem 不可再用")
            }
            systemValue
        }
    }

    /** 只有指定了 listen 的装配才有远程端口；local 无监听时为 None */
    public func localAddress(): Option<NetworkAddress> {
        synchronized(mutex) {
            match (managerValue) {
                case Some(m) => Some(m.getLocalAddress())
                case None => None<NetworkAddress>
            }
        }
    }

    /** 启动监听与远程收发；重复调用报错，失败时释放已启动的部分 */
    public func start(): Unit {
        synchronized(mutex) {
            if (!isCreated(stateValue)) {
                throw IllegalStateException("只能从 Created 启动，当前 ${stateValue}")
            }
            stateValue = LifecycleState.Starting
        }
        let manager = synchronized(mutex) { managerValue }
        let directory = synchronized(mutex) { directoryValue }
        let failure = try {
            // 目录先起：它是路由的前提；失败则不监听
            if (let Some(d) <- directory) { d.start() }
            if (let Some(m) <- manager) { m.start() }
            None<Exception>
        } catch (e: Exception) {
            Some(e)
        }
        match (failure) {
            case Some(e) =>
                if (let Some(m) <- manager) { try { m.stop() } catch (_: Exception) {} }
                if (let Some(d) <- directory) { try { d.stop() } catch (_: Exception) {} }
                try { systemValue.terminate() } catch (_: Exception) {}
                synchronized(mutex) { stateValue = LifecycleState.Closed }
                throw e
            case None =>
                synchronized(mutex) { stateValue = LifecycleState.Ready }
        }
    }

    /** 先停止监听与新连接，再终止 ActorSystem；重复调用无副作用 */
    public func close(): Unit {
        let alreadyClosed = synchronized(mutex) {
            if (isClosed(stateValue) || isDraining(stateValue)) {
                true
            } else {
                stateValue = LifecycleState.Draining
                false
            }
        }
        if (alreadyClosed) { return }
        let manager = synchronized(mutex) { managerValue }
        if (let Some(m) <- manager) {
            try { m.stop() } catch (_: Exception) {}
        }
        let directory = synchronized(mutex) { directoryValue }
        if (let Some(d) <- directory) {
            try { d.stop() } catch (_: Exception) {}
        }
        try { systemValue.terminate() } catch (_: Exception) {}
        synchronized(mutex) {
            managerValue = None
            stateValue = LifecycleState.Closed
        }
    }
}

/**
 * 只装配不启动：所有配置错误、缺 provider、证书读取失败都在这里报出，端口不会被占用。
 *
 * @param registry 连接 provider 注册表
 * @param directories 目录适配器注册表（默认内置 memory）；未注册所选目录时明确失败
 */
public func assemble(config: CactorConfig, registry: ProviderRegistry,
    directories!: DirectoryRegistry = builtinDirectoryProviders()): Assembly {
    let listener = match (config.listen) {
        case Some(address) => address
        case None => throw ConfigException("transport.listen", "local 模式当前需要显式监听地址")
    }
    let linkName = config.links[0]
    let provider = match (registry.link(linkName)) {
        case Some(p) => p
        case None => throw ConfigException("transport.links", "未注册连接 provider ${linkName}；已注册 ${formatNames(registry.linkNames())}")
    }
    // 目录适配器：先查再装配（"未安装所选适配器"在创建任何组件之前失败）
    var directoryHandle = None<DirectoryHandle>
    match (config.directory) {
        case Some(name) =>
            let dirProvider = match (directories.directory(name)) {
                case Some(p) => p
                case None => throw ConfigException("topology.directory",
                    "未注册目录适配器 ${name}；已注册 ${formatNames(directories.directoryNames())}")
            }
            if (!dirProvider.supports(config.mode)) {
                throw ConfigException("topology.directory",
                    "目录适配器 ${name} 不支持 ${config.mode.toString()} 模式")
            }
            let settings = DirectorySettings(numberOfPartitions: 64)
            directoryHandle = Some(dirProvider.create(config.mode, config.region, config.domain, settings))
        case None => ()
    }
    let security = loadSecurity(config)
    let system = CActorSystemFactory.create("cactor-${listener.toString()}")
    let manager = try {
        Some(provider.create(listener, security, config.requirePeerSubject))
    } catch (e: Exception) {
        system.terminate()
        if (let Some(d) <- directoryHandle) { try { d.stop() } catch (_: Exception) {} }
        throw ConfigException("transport", "provider ${linkName} 创建失败: ${e.message}")
    }
    Assembly(config, system, manager, directoryHandle)
}

func formatNames(names: Array<String>): String {
    if (names.isEmpty()) { return "<无>" }
    sort(names)
    String.join(names, delimiter: ", ")
}

func loadSecurity(config: CactorConfig): Option<TransportSecurity> {
    if (!config.links.contains("tcp-mtls")) {
        return None<TransportSecurity>
    }
    let (cert, key, ca) = (config.certFile.getOrThrow(), config.keyFile.getOrThrow(), config.caFile.getOrThrow())
    let tls = try {
        RemoteTls.fromPemFiles(cert, key, ca)
    } catch (e: Exception) {
        throw ConfigException("security", "加载证书失败（${cert}/${key}/${ca}）: ${e.message}")
    }
    Some<TransportSecurity>(tls)
}

func isClosed(s: LifecycleState): Bool {
    match (s) { case Closed => true; case _ => false }
}

func isDraining(s: LifecycleState): Bool {
    match (s) { case Draining => true; case _ => false }
}

func isCreated(s: LifecycleState): Bool {
    match (s) { case Created => true; case _ => false }
}
