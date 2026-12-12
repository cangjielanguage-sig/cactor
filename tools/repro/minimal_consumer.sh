#!/usr/bin/env bash
# 只复制门面的依赖闭包，防止工作区隐式提供 remote、stdx 或其他可选模块。
set -eo pipefail
cd "$(dirname "$0")/../.."
source tools/env.sh
root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
for module in foundation core runtime cactor; do
    mkdir "$root/$module"
    cp -R "modules/$module/src" "modules/$module/cjpm.toml" "$root/$module/"
done
mkdir -p "$root/app/src"
cd "$root/app"
cat > cjpm.toml <<'TOML'
[package]
name = "minimal_consumer"
version = "1.0.0"
cjc-version = "1.2.0"
output-type = "executable"
[dependencies]
cactor = { path = "../cactor" }
TOML
cat > src/main.cj <<'CJ'
package minimal_consumer
import cactor.api.CActorSystemFactory
main() {
    let system = CActorSystemFactory.create("minimal")
    system.terminate()
    ()
}
CJ
cjpm run
# 旧网络消费者显式声明 foundation，只使用既有接口。
cat >> cjpm.toml <<'TOML'
cactor_foundation = { path = "../foundation" }
TOML
cat > src/main.cj <<'CJ'
package minimal_consumer
import cactor_foundation.network.*
main(): Int64 {
    let address = NetworkAddress.parse("127.0.0.1:0")
    let transport: NetworkTransport = TransportFactory.createTransport(TransportProtocol.UDP, address)
    transport.setDataHandler({ _ => () })
    transport.start()
    try {
        let bound = transport.getLocalAddress()
        transport.send(bound, [1u8])
        if (bound.port > 0 && NetworkAddress.parse(bound.toString()).port == bound.port) { 0 } else { 1 }
    } finally {
        transport.stop()
    }
}
CJ
cjpm run
