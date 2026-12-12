/* CActor Bootstrap - 装配与生命周期。
 *
 * Created → Starting → Ready → Draining → Closed。装配阶段只做校验、provider 查找和证书加载；
 * 监听和线程只在 start 里产生。start 失败按逆序释放，close 可重复调用。
 * Managed / Mesh / Federated 尚未实现：显式抛 UnsupportedModeException，不创建任何组件。
 */
package cactor_bootstrap

import std.sync.*
import std.sort.*
import cactor.api.{CActorSystem, CActorSystemFactory}
import cactor_foundation.network.{NetworkAddress, TransportSecurity}
import cactor_remote.{SimpleRemoteManager, RemoteTls}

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
    private let mutex = Mutex()
    private var stateValue = LifecycleState.Created

    init(config: CactorConfig, system: CActorSystem, manager: Option<SimpleRemoteManager>) {
        this.configValue = config
        this.systemValue = system
        this.managerValue = manager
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
        let failure = try {
            if (let Some(m) <- manager) { m.start() }
            None<Exception>
        } catch (e: Exception) {
            Some(e)
        }
        match (failure) {
            case Some(e) =>
                if (let Some(m) <- manager) { try { m.stop() } catch (_: Exception) {} }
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
        try { systemValue.terminate() } catch (_: Exception) {}
        synchronized(mutex) {
            managerValue = None
            stateValue = LifecycleState.Closed
        }
    }
}

/** 只装配不启动：所有配置错误、缺 provider、证书读取失败都在这里报出，端口不会被占用 */
public func assemble(config: CactorConfig, registry: ProviderRegistry): Assembly {
    match (config.mode) {
            case Managed => throw UnsupportedModeException(config.mode, "W06（目录与所有权）")
            case Mesh => throw UnsupportedModeException(config.mode, "W08/W10（自动发现与 P2P）")
            case Federated => throw UnsupportedModeException(config.mode, "W12（联邦路由）")
        case Local => ()
    }
    let listener = match (config.listen) {
        case Some(address) => address
        case None => throw ConfigException("transport.listen", "local 模式当前需要显式监听地址")
    }
    let linkName = config.links[0]
    let provider = match (registry.link(linkName)) {
        case Some(p) => p
        case None => throw ConfigException("transport.links", "未注册连接 provider ${linkName}；已注册 ${formatNames(registry.linkNames())}")
    }
    let security = loadSecurity(config)
    let system = CActorSystemFactory.create("cactor-${listener.toString()}")
    let manager = try {
        Some(provider.create(listener, security, config.requirePeerSubject))
    } catch (e: Exception) {
        system.terminate()
        throw ConfigException("transport", "provider ${linkName} 创建失败: ${e.message}")
    }
    Assembly(config, system, manager)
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
