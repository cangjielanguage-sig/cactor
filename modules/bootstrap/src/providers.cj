/* CActor Bootstrap - 连接 provider：只有被显式注册的实现才能被装配。
 *
 * 低层模块不反向引用本文件；这里只持有接口和工厂，测试可以注册计数用替身验证
 * "无效配置不创建、不监听"。
 */
package cactor_bootstrap

import std.collection.*
import cactor_foundation.network.{NetworkAddress, TransportProtocol, TransportSecurity}
import cactor_remote.{SimpleRemoteManager, RemotingSettings, RemoteTls}

public interface LinkProvider {
    func name(): String

    /** 创建但不要启动：监听只由 Assembly.start 触发，失败校验不能让端口先被占用 */
    func create(local: NetworkAddress, security: Option<TransportSecurity>, requirePeerSubject: Bool): SimpleRemoteManager
}

public class ProviderRegistry {
    private let links = HashMap<String, LinkProvider>()

    public init() {}

    public func register(provider: LinkProvider): ProviderRegistry {
        let name = provider.name()
        if (name.isEmpty()) {
            throw IllegalArgumentException("provider 名称不能为空")
        }
        links[name] = provider
        this
    }

    public func link(name: String): Option<LinkProvider> {
        links.get(name)
    }

    public func linkNames(): Array<String> {
        links.keys().toArray()
    }
}

/** tcp / tcp-mtls 的内置实现；mTLS 的证书由装配层按配置加载后注入 */
class TcpLinkProvider <: LinkProvider {
    private let linkName: String

    init(linkName: String) {
        this.linkName = linkName
    }

    public func name(): String { linkName }

    public func create(local: NetworkAddress, security: Option<TransportSecurity>,
        requirePeerSubject: Bool): SimpleRemoteManager {
        let manager = SimpleRemoteManager(local, TransportProtocol.TCP)
        var settings = RemotingSettings.defaults()
        if (let Some(sec) <- security) {
            settings = settings.withTransportSecurity(sec)
        }
        if (requirePeerSubject) {
            settings = settings.withPeerSubjectRequired()
        }
        manager.configure(settings)
        manager
    }
}

/** 默认注册 tcp 与 tcp-mtls；调用方仍可覆盖或追加自己的 provider */
public func builtinProviders(): ProviderRegistry {
    ProviderRegistry().register(TcpLinkProvider("tcp")).register(TcpLinkProvider("tcp-mtls"))
}
