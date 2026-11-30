/*
 * CActor Website - 页面与文档内容
 *
 * 首页、基准、生态、路线图、文档索引、文档详情与 404。
 * 文档内容是对仓库 docs/ 的精简导读；代码示例统一交给 codeBlock 转义渲染。
 * 右侧「本页目录」由前端从 h2[id] 生成，因此这里的标题都带稳定锚点。
 */
package cactor_website

// ======================= 文档元数据 =======================

class DocMeta {
    let slug: String
    let title: String
    let group: String
    let desc: String

    init(slug: String, title: String, group: String, desc: String) {
        this.slug = slug
        this.title = title
        this.group = group
        this.desc = desc
    }
}

let DOC_GROUPS: Array<String> = ["入门", "核心", "能力", "分布式能力", "工程"]

let DOC_LIST: Array<DocMeta> = [
    DocMeta("getting-started", "快速开始", "入门", "安装依赖、编写第一个类型化 Actor、运行示例。"),
    DocMeta("typed-actors", "类型化 Actor", "核心", "枚举即协议、行为即函数、状态用返回新行为保存。"),
    DocMeta("supervision", "监督与容错", "核心", "重启 / 恢复 / 停止 / 上报，以及指数退避与 DeathWatch。"),
    DocMeta("persistence", "持久化", "能力", "事件日志、快照、DurableState 与崩溃恢复。"),
    DocMeta("streams", "流处理", "能力", "Reactive Streams 背压流与管道算子。"),
    DocMeta("cluster", "集群", "分布式能力", "成员协议、分片、单例、发布订阅、CRDT 与 Grains。"),
    DocMeta("testing", "测试", "工程", "TestProbe、BehaviorTestKit 与虚拟时钟 ManualTime。"),
    DocMeta("architecture", "模块与分层", "工程", "15 个模块的职责与依赖方向，以及门禁如何守住它。")
]

/// 文档条目
class Doc {
    let title: String
    let lead: String
    let body: String

    init(title: String, lead: String, body: String) {
        this.title = title
        this.lead = lead
        this.body = body
    }
}

// ======================= 代码示例 =======================

let HERO_SAMPLE = """
import cactor.api.{CActorSystemFactory}
import cactor_core.typed.*
import cactor_core.dsl.*

// 协议：一个 enum 就是消息协议，match 穷尽检查在编译期兜底
enum AgentCmd {
    | Ask(String, TypedActorRef<String>)
    | Remember(String)
}

// 行为：状态用「返回新行为」保存，不可变、无锁
func agent(memory: Array<String>): TypedBehavior<AgentCmd> {
    TypedBehaviors.receive<AgentCmd>({ ctx, cmd =>
        match (cmd) {
            case AgentCmd.Ask(question, replyTo) =>
                replyTo << "已收到：$@{question}（记忆 $@{memory.size} 条）"
                TypedBehaviors.same<AgentCmd>()
            case AgentCmd.Remember(fact) => agent(memory.concat([fact]))
        }
    })
}

main() {
    let system = CActorSystemFactory.create("agents")
    let assistant = system.typedActorOf<AgentCmd>(agent([]), "assistant")
    assistant << AgentCmd.Remember("用户偏好中文")
    let answer = TypedAsk.ask<AgentCmd, String>(
        assistant,
        { r => AgentCmd.Ask("今天的计划？", r) },
        3.seconds
    ).get(3.seconds)
    println(answer)
    system.terminate()
}
"""

let SUPERVISE_SAMPLE = """
let behavior = TypedBehaviors.withTimers<AgentCmd>({ timers =>
    timers.startTimerAtFixedRate("reflect", AgentCmd.Reflect, 30.seconds)
    agent([])
})

// 失败时重启，1 分钟内最多 3 次；退避重启用 restartWithBackoff
let supervised = TypedBehaviors.supervise(behavior)
    .onFailure(TypedSupervisorStrategy.restart().withLimit(3, 1.minutes))
"""

let CLUSTER_SAMPLE = """
// 集群分片：实体按 key 定位，空闲可钝化，宕机可恢复
let sharding = ClusterSharding(system)
let region = sharding.start(
    "orders",
    { ctx => orderBehavior() },
    ShardingSettings.withNumberOfShards(30)
)
region.tell(entityId, OrderCmd.Place(order))
"""

let INSTALL_SAMPLE = """
# 从仓颉中心仓安装（推荐）
[dependencies]
cactor          = "1.2.1"   # 门面 API（cactor / cactor.api / cactor.config）
cactor_core     = "1.2.1"   # Actor、Message 等核心类型
cactor_patterns = "1.2.1"   # Ask 等模式（按需）
"""

// ======================= 通用组件 =======================

func featureCard(icon: String, title: String, desc: String, href: String): String {
    return """
<a class="card feature" href="${href}">
  <div class="ico">${icon}</div>
  <h3>${title}</h3>
  <p>${desc}</p>
  <span class="card-more">了解更多</span>
</a>
"""
}

func statCell(value: String, label: String, note: String): String {
    return """
<div class="stat">
  <b>${value}</b>
  <span>${label}</span>
  <em>${note}</em>
</div>
"""
}

func layerRow(tag: String, name: String, desc: String): String {
    return """
<div class="layer">
  <span class="layer-tag">${tag}</span>
  <span class="layer-name">${name}</span>
  <span class="layer-desc">${desc}</span>
</div>
"""
}

func useCase(icon: String, title: String, desc: String): String {
    return """
<div class="usecase">
  <div class="usecase-ico">${icon}</div>
  <h3>${title}</h3>
  <p>${desc}</p>
</div>
"""
}

func moduleCard(name: String, pkg: String, desc: String, layer: String, status: String): String {
    return """
<div class="module">
  <div class="module-top">
    <span class="module-name">${name}</span>
    <span class="badge">${status}</span>
  </div>
  <code class="module-pkg">${pkg}</code>
  <p>${desc}</p>
  <span class="module-layer">${layer}</span>
</div>
"""
}

func timeline(phase: String, title: String, desc: String, items: Array<String>, state: String): String {
    let sb = StringBuilder()
    sb.append("""
<div class="tl-item ${state}">
  <div class="tl-dot"></div>
  <div class="tl-body">
    <div class="tl-phase">${phase}</div>
    <h3>${title}</h3>
    <p>${desc}</p>
    <ul>
""")
    for (item in items) {
        sb.append("<li>${item}</li>")
    }
    sb.append("""
    </ul>
  </div>
</div>
""")
    sb.toString()
}

// ======================= 首页 =======================

func installBox(): String {
    return """
<div class="install">
  <span class="install-label">安装</span>
  <code>cactor = "1.2.1"</code>
  <button class="copy-btn" type="button" data-copy='cactor = "1.2.1"'>复制</button>
</div>
"""
}

func codeTabs(): String {
    return """
<div class="tabs" data-tabs>
  <div class="tab-bar" role="tablist">
    <button class="tab is-active" type="button" data-tab="typed" role="tab">类型化 Actor</button>
    <button class="tab" type="button" data-tab="sup" role="tab">监督</button>
    <button class="tab" type="button" data-tab="cluster" role="tab">集群</button>
  </div>
  <div class="tab-panel is-active" data-panel="typed">${codeBlock(HERO_SAMPLE)}</div>
  <div class="tab-panel" data-panel="sup">${codeBlock(SUPERVISE_SAMPLE)}</div>
  <div class="tab-panel" data-panel="cluster">${codeBlock(CLUSTER_SAMPLE)}</div>
</div>
"""
}

func benchBar(name: String, cactor: String, cactorPct: Int64, akka: String, akkaPct: Int64, proto: String, protoPct: Int64): String {
    return """
<div class="bench-row">
  <div class="bench-name">${name}</div>
  <div class="bench-track"><div class="bench-bar is-us" style="width:${cactorPct}%"><span>${cactor}</span></div></div>
  <div class="bench-track"><div class="bench-bar" style="width:${akkaPct}%"><span>${akka}</span></div></div>
  <div class="bench-track"><div class="bench-bar" style="width:${protoPct}%"><span>${proto}</span></div></div>
</div>
"""
}

func benchLegend(): String {
    return """
<div class="bench-legend">
  <span><i class="dot us"></i>CActor</span>
  <span><i class="dot akka"></i>Akka / Pekko</span>
  <span><i class="dot proto"></i>protoactor-go</span>
</div>
"""
}

func landingPage(): String {
    let hero = """
<section class="hero">
  <div class="wrap hero-grid">
    <div class="hero-copy">
      <span class="eyebrow"><i></i> v${SITE_VERSION} · 12 个库模块已发布到仓颉中心仓</span>
      <h1>让 Agent 只写<span class="grad">做什么</span></h1>
      <p class="hero-sub">调度、隔离与容错交给 CActor</p>
      <p class="lead">CActor 是仓颉语言的 Actor 模型库，定位为 AI Agent 的底层运行时：私有上下文承载状态，串行邮箱消除锁，监督树处理失败，位置透明连接多节点。</p>
      ${installBox()}
      <div class="hero-actions">
        <a class="btn btn-primary" href="/docs/getting-started">快速开始</a>
        <a class="btn btn-ghost" href="/benchmarks">查看基准</a>
        <a class="btn btn-ghost" href="/#demo">在线演示</a>
      </div>
      <div class="chips">
        <span>枚举即协议</span>
        <span>编译期分派</span>
        <span>监督树</span>
        <span>位置透明</span>
        <span>888 B / Actor</span>
      </div>
    </div>
    <div class="hero-visual">
      ${codeTabs()}
    </div>
  </div>
</section>
"""

    let stats = """
<section class="section tight">
  <div class="wrap">
    <div class="stats">
      ${statCell("14.0M", "单 Actor 吞吐 / 秒", "基线 · 单核消息处理")}
      ${statCell("1.0µs", "ping-pong P50", "P99 2.0µs")}
      ${statCell("888 B", "单 Actor 存活堆", "目标 ≤ 900 B")}
      ${statCell("12", "可发布库模块", "统一版本 1.2.1")}
    </div>
  </div>
</section>
"""

    let features = """
<section class="section" id="features">
  <div class="wrap">
    <div class="section-head">
      <span class="kicker">CORE CAPABILITIES</span>
      <h2>一套运行时，覆盖 Agent 的四件事</h2>
      <p>状态、并发、失败、位置——Agent 需要承载的正是 Actor 模型要解决的问题。</p>
    </div>
    <div class="grid-3">
      ${featureCard("◈", "类型化 Actor", "行为是函数：onMessage(msg, ctx) 返回新行为。枚举即协议，match 穷尽检查在编译期发现漏处理的消息。", "/docs/typed-actors")}
      ${featureCard("⛨", "监督与容错", "OneForOne / OneForAll / Escalate 与指数退避重启；默认策略与 Akka 一致，DeathWatch 感知其他 Actor 停止。", "/docs/supervision")}
      ${featureCard("⇄", "位置透明", "本地与远程引用共用同一套 tell / ask / watch；可靠投递、握手鉴权与 TLS 1.3 双向认证。", "/docs/architecture")}
      ${featureCard("◍", "集群能力", "gossip 成员协议、脑裂处理、Cluster Singleton、分片与 remember-entities、PubSub、CRDT 与 Grains。", "/docs/cluster")}
      ${featureCard("▤", "持久化", "文件事件日志、快照、事件溯源、DurableState 乐观并发；崩溃恢复有 kill -9 零丢失验证。", "/docs/persistence")}
      ${featureCard("≋", "流与测试", "Reactive Streams 背压流；TestProbe、BehaviorTestKit 与虚拟时钟 ManualTime，异步断言不靠 sleep。", "/docs/testing")}
    </div>
  </div>
</section>
"""

    let bench = """
<section class="section" id="bench">
  <div class="wrap">
    <div class="section-head">
      <span class="kicker">PERFORMANCE</span>
      <h2>单 Actor 吞吐与延迟领先</h2>
      <p>同一台机器（macOS arm64 14 核）上的历史基线对比。硬件相关，仅作量级参考。</p>
    </div>
    <div class="bench">
      <div class="bench-head">
        <div class="bench-name">指标</div>
        <div>CActor</div>
        <div>Akka / Pekko</div>
        <div>protoactor-go</div>
      </div>
      ${benchBar("单 Actor 吞吐", "14.0M", 100, "8.58M", 61, "3.67M", 26)}
      ${benchBar("扇出 8×100", "17.0M", 53, "32.0M", 100, "22.3M", 70)}
      ${benchBar("多对 ping-pong", "55.0M", 77, "—", 0, "71.7M", 100)}
      ${benchLegend()}
    </div>
    <div class="bench-actions">
      <a class="btn btn-ghost" href="/benchmarks">完整基准与方法</a>
      <span class="muted">单位：msg/s；数字来自 2026-11-05 基线文件。</span>
    </div>
  </div>
</section>
"""

    let arch = """
<section class="section" id="architecture">
  <div class="wrap">
    <div class="section-head">
      <span class="kicker">ARCHITECTURE</span>
      <h2>分层清晰，依赖只能向下</h2>
      <p>cjpm workspace 由 15 个模块组成；CI 用 check_module_deps.py 拦住任何反向依赖。</p>
    </div>
    <div class="arch-grid">
      <div class="layers">
        ${layerRow("基础", "foundation", "队列 / 内存 / 序列化 / 网络 / 配置 / 监控")}
        ${layerRow("核心", "core · patterns", "Actor、监督、类型化 API；Ask / 路由 / 背压")}
        ${layerRow("运行时", "runtime · cactor", "邮箱、调度器、Guardian、生命周期与统一门面")}
        ${layerRow("通信", "remote · persistence · streams", "TCP 与 TLS、事件日志与快照、Reactive Streams")}
        ${layerRow("分布式", "cluster", "成员协议、分片、单例、PubSub、CRDT、Grains")}
        ${layerRow("可选平台", "platform", "受监督执行、可睡眠会话、Durable Streams、MCP server")}
        ${layerRow("应用", "tests · examples", "单元与集成测试、真实应用型示例")}
      </div>
      <div class="arch-note">
        <h3>设计原则</h3>
        <ul>
          <li><b>零外部依赖</b>：foundation / core / runtime / patterns / persistence 不依赖 stdx，能力经接口注入。</li>
          <li><b>无环分层</b>：<code class="inline">check_module_deps.py</code> 在 CI 强制执行。</li>
          <li><b>门面收敛</b>：统一 <code class="inline">ActorSystemSettings</code>，实现降为 internal。</li>
          <li><b>可验证</b>：TLS 多进程、宕机重启、kill -9 日志、跨进程租约都有脚本取证。</li>
        </ul>
        <a class="btn btn-ghost" href="/docs/architecture">查看模块表</a>
      </div>
    </div>
  </div>
</section>
"""

    let usecases = """
<section class="section" id="usecases">
  <div class="wrap">
    <div class="section-head">
      <span class="kicker">USE CASES</span>
      <h2>适合长驻、有状态、会失败的工作负载</h2>
      <p>这些场景共同点：需要把并发与故障隔离在单实体内部，而不是让调用方处理。</p>
    </div>
    <div class="grid-4">
      ${useCase("🤖", "AI Agent 运行时", "每个会话一个 Actor，串行邮箱承载对话与工具调用；长调用用 ThreadPerActor 隔离，失败交给监督树重启。")}
      ${useCase("🎮", "实时协作 / 游戏后端", "房间、对局、玩家状态天然是实体；分片 + 单例 + 发布订阅支撑跨节点广播。")}
      ${useCase("📡", "IoT 设备孪生", "每个设备一个虚拟 Actor，影子状态持久化；断线重连后从 DurableState 恢复。")}
      ${useCase("🧾", "事件驱动后端", "事件日志 + 读模型投影；分片实体与 CRDT 支撑多节点一致视图。")}
    </div>
  </div>
</section>
"""

    let quickstart = """
<section class="section tight" id="quickstart">
  <div class="wrap">
    <div class="section-head">
      <span class="kicker">QUICK START</span>
      <h2>三步跑起第一个 Actor</h2>
    </div>
    <div class="steps">
      <div class="step"><span class="step-no">1</span><h3>添加依赖</h3><p>从中心仓安装 <code class="inline">cactor</code> 与 <code class="inline">cactor_core</code>。</p></div>
      <div class="step"><span class="step-no">2</span><h3>定义协议</h3><p>写一个 <code class="inline">enum</code> 作为消息协议。</p></div>
      <div class="step"><span class="step-no">3</span><h3>启动系统</h3><p><code class="inline">CActorSystemFactory.create</code> 后发送消息。</p></div>
    </div>
  </div>
</section>
"""

    let demo = """
<section class="section" id="demo">
  <div class="wrap">
    <div class="section-head">
      <span class="kicker">LIVE DEMO</span>
      <h2>在线演示：一个串行 Actor</h2>
      <p>这个页面本身由 Lou Web 框架承载。每次请求都投递给同一个 Actor，它一次只处理一条消息，因此回复里的序号严格递增。</p>
    </div>
    <div class="demo-grid">
      <div>
        <div class="notice">
          演示用 <code class="inline">Mutex</code> 保护单一状态，刻意复刻 Actor 邮箱的「串行消费」语义：外部并发调用，内部永不并行写。
        </div>
        <ul class="check-list">
          <li>POST <code class="inline">/api/echo</code>，表单字段 <code class="inline">text</code></li>
          <li>返回 <code class="inline">reply</code> / <code class="inline">seq</code> / <code class="inline">processed</code></li>
          <li>只读查询：<code class="inline">GET /api/health</code>、<code class="inline">GET /api/stats</code></li>
        </ul>
      </div>
      <div>
        <form class="demo-form" id="demo-form" autocomplete="off">
          <input id="demo-text" name="text" placeholder="输入一条消息，例如：你好，CActor" value="你好，CActor"/>
          <button class="btn btn-primary" type="submit">发送</button>
        </form>
        <div class="demo-out" id="demo-out">等待发送...</div>
        <div class="demo-meta" id="demo-meta"><span class="pill">串行邮箱</span> 一次一条，内部无锁。</div>
      </div>
    </div>
  </div>
</section>
"""

    let cta = """
<section class="section">
  <div class="wrap">
    <div class="cta">
      <div>
        <h2>从一个最小的 Agent 开始</h2>
        <p>三行依赖，一个 enum 协议，就能跑起类型化 Actor。</p>
      </div>
      <div class="cta-actions">
        <a class="btn btn-primary" href="/docs/getting-started">快速开始</a>
        <a class="btn btn-ghost" href="https://atomgit.com/Cangjie-SIG/cactor" target="_blank" rel="noopener">源码仓库</a>
      </div>
    </div>
  </div>
</section>
"""

    let body = hero + stats + features + bench + arch + usecases + quickstart + demo + cta
    return layout("仓颉 Actor 模型库 · AI Agent 的底层运行时", "home", body)
}

// ======================= 基准页 =======================

func benchmarksPage(): String {
    let body = """
<section class="page-hero">
  <div class="wrap">
    <span class="kicker">BENCHMARKS</span>
    <h1>基准测试</h1>
    <p>同一台机器（macOS arm64 14 核）上的历史基线。数字与硬件、负载强相关，只用于判断量级与相对位置。</p>
  </div>
</section>
<section class="section tight">
  <div class="wrap">
    <div class="stats">
      ${statCell("14.0M", "单 Actor 吞吐 / 秒", "优于 Akka 8.58M")}
      ${statCell("1.0µs", "ping-pong P50", "Akka 2.25µs · protoactor 10.5µs")}
      ${statCell("17.0M", "扇出 8×100 / 秒", "Akka 32.0M · protoactor 22.3M")}
      ${statCell("888 B", "单 Actor 存活堆", "100 万 Actor 场景优化后")}
    </div>
  </div>
</section>
<section class="section">
  <div class="wrap">
    <div class="bench">
      <div class="bench-head">
        <div class="bench-name">指标</div>
        <div>CActor</div>
        <div>Akka / Pekko</div>
        <div>protoactor-go</div>
      </div>
      ${benchBar("单 Actor 吞吐", "14.0M", 100, "8.58M", 61, "3.67M", 26)}
      ${benchBar("扇出 8×100", "17.0M", 53, "32.0M", 100, "22.3M", 70)}
      ${benchBar("多对 ping-pong", "55.0M", 77, "—", 0, "71.7M", 100)}
      ${benchBar("类型化互发", "25.0M", 100, "—", 0, "—", 0)}
      ${benchLegend()}
    </div>
  </div>
</section>
<section class="section tight">
  <div class="wrap">
    <div class="table-wrap">
      <table class="data-table">
        <thead><tr><th>指标</th><th>CActor</th><th>Akka / Pekko</th><th>protoactor-go</th></tr></thead>
        <tbody>
          <tr><td>单 Actor 吞吐</td><td class="us">14.0M msg/s</td><td>8.58M msg/s</td><td>3.67M msg/s</td></tr>
          <tr><td>扇出 8×100</td><td class="us">17.0M msg/s</td><td>32.01M msg/s</td><td>22.26M msg/s</td></tr>
          <tr><td>多对 ping-pong</td><td class="us">55.0M msg/s</td><td>—</td><td>67.0–71.7M msg/s</td></tr>
          <tr><td>ping-pong P50 / P99</td><td class="us">1.0 / 2.0 µs</td><td>2.25 / 8.75 µs</td><td>10.5 / 28.5 µs</td></tr>
          <tr><td>100 万 Actor 创建 / 排空 / 停止</td><td class="us">1100 / 400 / 2000 ms</td><td>—</td><td>—</td></tr>
          <tr><td>每 Actor 存活堆</td><td class="us">888 B</td><td>数百 B</td><td>~KB</td></tr>
        </tbody>
      </table>
    </div>
    <div class="notice" style="margin-top:20px">
      诚实说明：以上数字来自 2026-11-05 基线文件；2026-11-22 负载较高时的参考跑明显回退。
      性能类结论在空闲机器重测前保持「功能完成、数字待测」。复现方式见仓库 <code class="inline">tools/bench_gate.sh</code> 与 <code class="inline">bench/</code>。
    </div>
  </div>
</section>
"""
    return layout("基准测试", "benchmarks", body)
}

// ======================= 生态页 =======================

func ecosystemPage(): String {
    let body = """
<section class="page-hero">
  <div class="wrap">
    <span class="kicker">ECOSYSTEM</span>
    <h1>模块生态</h1>
    <p>12 个可发布库模块 + 测试与示例，统一版本发布到仓颉中心仓；能力自底向上组合，依赖只能向下。</p>
  </div>
</section>
<section class="section tight">
  <div class="wrap">
    <h2 class="group-title">基础与核心</h2>
    <div class="grid-3">
      ${moduleCard("foundation", "cactor_foundation", "队列、内存、序列化、网络、配置、DI、监控、断路器。", "L0 基础", "稳定")}
      ${moduleCard("core", "cactor_core", "Actor、ActorRef、ActorSystem、Message、监督、类型化 Actor。", "L1 核心", "稳定")}
      ${moduleCard("patterns", "cactor_patterns", "Ask、路由、背压与通用模式。", "L3 模式", "稳定")}
      ${moduleCard("macros", "cactor_macros", "Actor DSL 宏：@actorReceive / @Message / @StateMachine。", "独立编译期", "稳定")}
    </div>
    <h2 class="group-title">运行时与通信</h2>
    <div class="grid-3">
      ${moduleCard("runtime", "cactor_runtime", "mailbox、dispatcher、guardian、registry、生命周期。", "L2 运行时", "稳定")}
      ${moduleCard("cactor", "cactor", "对外统一门面：cactor / cactor.api / cactor.config。", "L4 门面", "稳定")}
      ${moduleCard("streams", "cactor_streams", "Reactive Streams 背压流与管道算子。", "L5 流", "稳定")}
      ${moduleCard("remote", "cactor_remote", "TCP、可靠通道、远程 ask/watch、TLS 1.3。", "L2 通信", "稳定")}
      ${moduleCard("persistence", "cactor_persistence", "事件日志、快照、类型化持久化、DurableState。", "L2 持久化", "稳定")}
      ${moduleCard("cluster", "cactor_cluster", "成员协议、分片、单例、PubSub、CRDT、Grains。", "L5 分布式", "稳定")}
    </div>
    <h2 class="group-title">平台与工具</h2>
    <div class="grid-3">
      ${moduleCard("platform", "cactor_platform", "受监督执行、可睡眠会话、Durable Streams、Edge、MCP server、AuthGate。", "L6 可选", "可选")}
      ${moduleCard("testkit", "cactor_testkit", "TestProbe、BehaviorTestKit、ManualTime 虚拟时钟。", "测试工具", "工具")}
      ${moduleCard("xstate", "cactor_xstate", "状态机模块。已冻结，新代码请用 @StateMachine，计划 12 个月后移除。", "L6 实验", "冻结")}
    </div>
  </div>
</section>
<section class="section tight">
  <div class="wrap">
    <div class="cta">
      <div>
        <h2>从中心仓安装</h2>
        <p>所有库模块统一版本，按需引入。</p>
      </div>
      <div>${installBox()}</div>
    </div>
  </div>
</section>
"""
    return layout("模块生态", "ecosystem", body)
}

// ======================= 路线图页 =======================

func roadmapPage(): String {
    let done: Array<String> = [
        "1.2.0：升级到仓颉 1.2.0，拆分为多模块 workspace，补齐核心运行时语义",
        "1.2.1：12 个库模块发布到仓颉中心仓"
    ]
    let next: Array<String> = [
        "空闲机器上重跑基准，判定扇出 / 批量投递 / 线格式指标",
        "2.0.0 线格式发布：短类型 id、压缩、分片与新老互操作说明",
        "移除已弃用 API（CQRSBus / ReadModel 等）"
    ]
    let long: Array<String> = [
        "cactor_platform 平台原语作为可选能力继续完善",
        "与 pic 的插件化集成（Agent 语义归 pic，CActor 只做运行时）",
        "xstate 冻结期结束后按计划移除"
    ]
    let body = """
<section class="page-hero">
  <div class="wrap">
    <span class="kicker">ROADMAP</span>
    <h1>路线图</h1>
    <p>以「是否阻塞用户价值」排序：先量化验收，再谈线格式发布；Agent 语义不在本仓库实现。</p>
  </div>
</section>
<section class="section">
  <div class="wrap">
    <div class="timeline">
      ${timeline("已发布", "1.2.0 / 1.2.1", "运行时语义与模块化落地，12 个库模块上架中心仓。", done, "done")}
      ${timeline("下一步", "量化验收与 2.0.0 线格式", "功能代码已就位，剩余是把性能数字与线格式发布收口。", next, "current")}
      ${timeline("长期", "平台原语与生态", "平台层保持可选；Agent 语义由 pic 承担，CActor 只提供底层能力。", long, "later")}
    </div>
    <div class="notice" style="margin-top:28px">
      路线图以仓库 <code class="inline">ROADMAP.md</code> 与 <code class="inline">docs/plan/</code> 为准；本页只做摘要。
    </div>
  </div>
</section>
"""
    return layout("路线图", "roadmap", body)
}

// ======================= 文档索引 =======================

func docsIndexPage(): String {
    let sb = StringBuilder()
    sb.append("""
<section class="page-hero">
  <div class="wrap">
    <span class="kicker">DOCUMENTATION</span>
    <h1>文档中心</h1>
    <p>从安装、类型化 Actor，到监督、持久化、集群与测试。每篇都是可运行的要点导读，完整细节见仓库 docs/。</p>
  </div>
</section>
<section class="section tight">
  <div class="wrap">
    <div class="doc-cards">
""")
    for (meta in DOC_LIST) {
        sb.append("""
<a class="doc-card" href="/docs/${meta.slug}">
  <div class="k">${meta.group}</div>
  <h3>${meta.title}</h3>
  <p>${meta.desc}</p>
  <span class="card-more">阅读</span>
</a>
""")
    }
    sb.append("""
    </div>
  </div>
</section>
""")
    return layout("文档中心", "docs", sb.toString())
}

// ======================= 文档详情 =======================

func findDoc(slug: String): ?Doc {
    if (slug == "getting-started") {
        return Some(Doc("快速开始", "安装依赖并跑起你的第一个类型化 Actor。", gettingStartedBody()))
    }
    if (slug == "typed-actors") {
        return Some(Doc("类型化 Actor", "枚举即协议，行为是函数，状态是不可变的返回值。", typedActorsBody()))
    }
    if (slug == "supervision") {
        return Some(Doc("监督与容错", "失败是常态：把重启策略写进 Actor 的构造里。", supervisionBody()))
    }
    if (slug == "persistence") {
        return Some(Doc("持久化", "事件日志、快照与 DurableState，崩溃后状态可恢复。", persistenceBody()))
    }
    if (slug == "streams") {
        return Some(Doc("流处理", "带背压的 Reactive Streams，以及与 Actor 的组合。", streamsBody()))
    }
    if (slug == "cluster") {
        return Some(Doc("集群", "从单进程扩展到多节点：成员、分片、单例与分布式数据。", clusterBody()))
    }
    if (slug == "testing") {
        return Some(Doc("测试", "同步行为测试、探针与虚拟时钟，异步断言不靠 sleep。", testingBody()))
    }
    if (slug == "architecture") {
        return Some(Doc("模块与分层", "15 个模块自底向上组合，依赖方向由 CI 门禁强制执行。", architectureBody()))
    }
    return None
}

func docIndex(slug: String): Int64 {
    var i = 0
    while (i < DOC_LIST.size) {
        if (DOC_LIST[i].slug == slug) {
            return i
        }
        i = i + 1
    }
    return -1
}

func sidebarHtml(active: String): String {
    let sb = StringBuilder()
    sb.append("""
<aside class="docs-side" aria-label="文档导航">
  <div class="side-search">
    <button class="search-trigger small" type="button"><span>搜索文档</span><kbd>⌘K</kbd></button>
  </div>
""")
    for (group in DOC_GROUPS) {
        var groupHas = false
        for (meta in DOC_LIST) {
            if (meta.group == group) {
                groupHas = true
            }
        }
        if (groupHas) {
            sb.append("  <div class=\"side-group\">${group}</div>\n")
            for (meta in DOC_LIST) {
                if (meta.group == group) {
                    var cls = ""
                    if (meta.slug == active) {
                        cls = "is-active"
                    }
                    sb.append("  <a class=\"${cls}\" href=\"/docs/${meta.slug}\">${meta.title}</a>\n")
                }
            }
        }
    }
    sb.append("</aside>")
    sb.toString()
}

func prevNextHtml(slug: String): String {
    let idx = docIndex(slug)
    if (idx < 0) {
        return ""
    }
    let sb = StringBuilder()
    sb.append("<nav class=\"prev-next\" aria-label=\"文档翻页\">")
    if (idx > 0) {
        let prev = DOC_LIST[idx - 1]
        sb.append("""
<a class="pn prev" href="/docs/${prev.slug}"><span>上一篇</span><b>${prev.title}</b></a>
""")
    } else {
        sb.append("<span></span>")
    }
    if (idx + 1 < DOC_LIST.size) {
        let next = DOC_LIST[idx + 1]
        sb.append("""
<a class="pn next" href="/docs/${next.slug}"><span>下一篇</span><b>${next.title}</b></a>
""")
    }
    sb.append("</nav>")
    sb.toString()
}

func docCrumb(meta: DocMeta): String {
    return """
<nav class="crumb" aria-label="面包屑">
  <a href="/docs">文档</a>
  <span>/</span>
  <a href="/docs">${meta.group}</a>
  <span>/</span>
  <b>${meta.title}</b>
</nav>
"""
}

func docsShell(active: String, doc: Doc): String {
    let meta = DOC_LIST[docIndex(active)]
    let body = """
<div class="wrap docs-layout">
  ${sidebarHtml(active)}
  <article class="doc">
    ${docCrumb(meta)}
    <h1>${doc.title}</h1>
    <p class="doc-lead">${doc.lead}</p>
    ${doc.body}
    ${prevNextHtml(active)}
  </article>
  <aside class="doc-toc" aria-label="本页目录">
    <div class="toc-head">本页目录</div>
    <div id="toc-links"></div>
  </aside>
</div>
"""
    return layout(doc.title + " · 文档", active, body)
}

func docPage(doc: Doc, slug: String): String {
    return docsShell(slug, doc)
}

func notFoundPage(): String {
    let body = """
<section class="wrap notfound">
  <div class="nf-code">404</div>
  <h1>这个页面不存在</h1>
  <p>可能是链接过期，或文档已改名。试试全局搜索，或回到首页。</p>
  <div class="nf-actions">
    <button class="btn btn-primary search-trigger" type="button">搜索文档</button>
    <a class="btn btn-ghost" href="/">返回首页</a>
    <a class="btn btn-ghost" href="/docs">文档中心</a>
  </div>
</section>
"""
    return layout("页面不存在", "", body)
}

// ======================= 搜索索引 =======================

/// 生成前端搜索索引（文档 + 主要页面）。标题与描述来自 DOC_LIST，避免两份数据漂移。
func searchIndexJson(): String {
    let sb = StringBuilder()
    sb.append("[")
    var first = true
    for (meta in DOC_LIST) {
        if (!first) {
            sb.append(",")
        }
        first = false
        sb.append("{\"t\":\"")
        sb.append(jsonEscape(meta.title))
        sb.append("\",\"s\":\"/docs/")
        sb.append(jsonEscape(meta.slug))
        sb.append("\",\"g\":\"")
        sb.append(jsonEscape(meta.group))
        sb.append("\",\"d\":\"")
        sb.append(jsonEscape(meta.desc))
        sb.append("\"}")
    }
    let pages: Array<Array<String>> = [
        ["基准测试", "/benchmarks", "性能", "吞吐、延迟与内存的对比和方法说明"],
        ["模块生态", "/ecosystem", "生态", "12 个库模块与分层职责"],
        ["路线图", "/roadmap", "项目", "已发布、下一步与长期方向"]
    ]
    for (p in pages) {
        sb.append(",")
        sb.append("{\"t\":\"")
        sb.append(jsonEscape(p[0]))
        sb.append("\",\"s\":\"")
        sb.append(jsonEscape(p[1]))
        sb.append("\",\"g\":\"")
        sb.append(jsonEscape(p[2]))
        sb.append("\",\"d\":\"")
        sb.append(jsonEscape(p[3]))
        sb.append("\"}")
    }
    sb.append("]")
    sb.toString()
}

// ======================= 各文档正文 =======================

func gettingStartedBody(): String {
    let source = """
git clone https://atomgit.com/Cangjie-SIG/cactor.git
cd cactor
source tools/env.sh   # 仓颉环境 + stdx 路径
cjpm build
./target/release/bin/cactor_examples.hello_world_demo
"""
    return """
<div class="notice">CActor 目前要求仓颉 SDK 1.2.0。使用 cactor_remote / cactor_cluster 时，需把 <code class="inline">CANGJIE_STDX_PATH</code> 指向本机 stdx 静态库目录。</div>
<h2 id="install">安装</h2>
<p>12 个库模块统一发布到仓颉中心仓，版本一致。</p>
${codeBlock(INSTALL_SAMPLE)}
<h2 id="first-actor">第一个 Actor</h2>
<p>消息协议是一个 <code class="inline">enum</code>，行为是一个返回新行为的函数：</p>
${codeBlock(HERO_SAMPLE)}
<h2 id="build">从源码构建</h2>
${codeBlock(source)}
<h2 id="next">下一步</h2>
<ul>
  <li><a href="/docs/typed-actors">类型化 Actor</a>：理解行为组合子与状态保存。</li>
  <li><a href="/docs/supervision">监督与容错</a>：让失败可恢复。</li>
  <li><a href="/docs/testing">测试</a>：用虚拟时钟写确定性测试。</li>
</ul>
"""
}

func typedActorsBody(): String {
    let behaviors = """
// 行为组合子（对标 Akka Typed）
TypedBehaviors.setup    // 启动时建状态
TypedBehaviors.receive  // 处理消息
TypedBehaviors.same     // 保持当前行为（状态不变）
TypedBehaviors.stopped  // 停止
TypedBehaviors.withTimers / withStash / intercept / supervise
"""
    let ask = """
// 引用：tell 用 <<，ask 返回 Future
assistant << AgentCmd.Remember("用户偏好中文")
let reply = TypedAsk.ask<AgentCmd, String>(
    assistant,
    { r => AgentCmd.Ask("今天做什么？", r) },
    3.seconds
).get(3.seconds)
"""
    return """
<h2 id="why-typed">为什么是类型化</h2>
<p>消息协议就是一个 enum，<code class="inline">match</code> 的穷尽检查在编译期发现漏处理的分支；不需要运行期 <code class="inline">instanceof</code> 判断，也不会静默丢弃不匹配的消息。</p>
<h2 id="behavior">行为是函数</h2>
<p>行为签名是 <code class="inline">onMessage(msg, ctx) -&gt; TypedBehavior&lt;T&gt;</code>。状态不放在可变字段里，而是通过「返回新行为」保存：</p>
${codeBlock(HERO_SAMPLE)}
<h2 id="combinators">常用组合子</h2>
${codeBlock(behaviors)}
<h2 id="tell-ask">发送与询问</h2>
${codeBlock(ask)}
<h2 id="dsl">DSL</h2>
<ul>
  <li><code class="inline">100.millis</code>、<code class="inline">3.seconds</code>：时间字面量。</li>
  <li><code class="inline">ref &lt;&lt; a &lt;&lt; b</code>：连续发送。</li>
  <li><code class="inline">@actorReceive</code>：按 <code class="inline">onXxx(msg, ctx)</code> 生成 receive；同一类型写两个处理方法会编译期报错。</li>
</ul>
"""
}

func supervisionBody(): String {
    return """
<h2 id="strategies">策略</h2>
<p>子 Actor 失败时，由父 Actor 的监督策略决定：</p>
<ul>
  <li><b>Restart</b>：丢弃当前状态，用初始行为重启。</li>
  <li><b>Resume</b>：忽略这次失败，继续处理下一条消息。</li>
  <li><b>Stop</b>：停止该 Actor。</li>
  <li><b>Escalate</b>：交给上一层决定。</li>
</ul>
<p>经典 API 默认策略与 Akka 一致：启动失败 / Kill / DeathPact → Stop，其余异常 → Restart。</p>
<h2 id="declarative">声明式监督</h2>
${codeBlock(SUPERVISE_SAMPLE)}
<h2 id="backoff">指数退避</h2>
<p>类型化用 <code class="inline">TypedSupervisorStrategy.restartWithBackoff(min, max, randomFactor)</code>，经典用 <code class="inline">BackoffSupervisionStrategy(BackoffPolicy(...))</code>，两者共用同一套退避算法（抖动、自动复位、次数上限）。退避期间返回 <code class="inline">RestartAfter</code>，Actor 挂起而不是忙等。</p>
<h2 id="deathwatch">DeathWatch</h2>
<p><code class="inline">watch</code> / <code class="inline">unwatch</code> / <code class="inline">watchWith</code> 感知其他 Actor 停止；未处理的 <code class="inline">TypedTerminated</code> 即 DeathPact。</p>
"""
}

func persistenceBody(): String {
    let sample = """
// 事件溯源：状态 = 初始状态 + 事件重放
let behavior = DurableStateBehaviors.eventSourced(
    initialState,
    { state, event => state.apply(event) },
    { ctx, cmd => /* 处理命令，产出事件 */ }
)
"""
    return """
<h2 id="three">三种持久化</h2>
<ul>
  <li><b>事件日志</b>：追加写 + CRC + fsync，kill -9 后零丢失（6 轮验证）。</li>
  <li><b>快照</b>：控制重放成本。</li>
  <li><b>DurableState</b>：单值状态 + 修订号 CAS 的乐观并发。</li>
</ul>
<h2 id="event-sourcing">事件溯源 Actor</h2>
${codeBlock(sample)}
<h2 id="storage">存储选择</h2>
<p>文件实现开箱即用（<code class="inline">FileDurableStateStore</code>），并支持按 URI 选择存储的插件注册表；fencing token 用来拒绝过期写者。</p>
<div class="notice">持久化模块保持零外部依赖，存储能力通过接口注入，便于替换为数据库或对象存储。</div>
"""
}

func streamsBody(): String {
    let sample = """
// 带背压的流：下游不消费，上游就不生产
source
  .map({ x => transform(x) })
  .filter({ x => x.valid })
  .runWith(sink)
"""
    return """
<h2 id="reactive">Reactive Streams</h2>
<p>CActor 提供完整的背压流实现与管道算子：生产速度由下游需求驱动，慢消费者不会把内存撑爆。Streams 与 Actor 可组合：Actor 可以作为流的源或汇。</p>
${codeBlock(sample)}
<h2 id="remote">与远程结合</h2>
<p><code class="inline">StreamRef</code> 把流延伸到跨节点，信用背压沿调用链传播；配合 <code class="inline">BackpressuredRef</code> 与 <code class="inline">askWithBackpressure</code>，<code class="inline">tell</code> 路径也能显式表达「下游现在很忙」。</p>
"""
}

func clusterBody(): String {
    return """
<h2 id="membership">成员与故障</h2>
<p>gossip 成员协议传播可达性表；脑裂用纯函数决策（KeepMajority / KeepOldest / StaticQuorum），非对称分区中的间接连接成员会被 down。</p>
<h2 id="sharding">分片与虚拟 Actor</h2>
${codeBlock(CLUSTER_SAMPLE)}
<p>集群分片支持 remember-entities 与空闲钝化；<code class="inline">Grains</code>（对标 Orleans）按需激活、单一激活、空闲停用、宕机后重新激活。</p>
<h2 id="ddata">分布式数据</h2>
<p><code class="inline">cactor_cluster.ddata</code> 提供 CRDT 与 Replicator：增量推送、摘要式反熵、Majority / All 读写，节点移除后由 Leader 两阶段 pruning 合并数据。</p>
<h2 id="verification">验证方式</h2>
<p>多节点、网络分区与多进程宕机都有脚本验证（<code class="inline">cluster_demo.sh</code>、<code class="inline">cluster_crash_demo.sh</code>），不是纸面能力。</p>
"""
}

func testingBody(): String {
    let sample = """
// 同步行为测试：断言 Effect，不需要真实线程
let kit = BehaviorTestKit(supervised)
kit.run(AgentCmd.Remember("偏好中文"))
kit.expectEffect(...)

// 真实运行时 + 虚拟时钟：先确认定时器已登记，再推进时间
let time = ManualTime()
time.awaitPending(1)
time.timePasses(30.seconds)
probe.expectMsg(AgentCmd.Reflect)
"""
    return """
<h2 id="toolbox">测试工具箱</h2>
<ul>
  <li><code class="inline">TestInbox</code> / <code class="inline">TestProbe</code>：接收并断言消息。</li>
  <li><code class="inline">BehaviorTestKit</code>：同步执行行为，断言 Effect。</li>
  <li><code class="inline">ManualTime</code>：虚拟时钟，定时器与接收超时不再依赖真实等待。</li>
</ul>
${codeBlock(sample)}
<h2 id="rules">断言规则</h2>
<div class="notice">异步断言用 <code class="inline">awaitCondition</code> / <code class="inline">TestProbe</code> 等待条件，不要 sleep 固定时长。带定时器的真实运行时用例用 <code class="inline">ActorTestKit(name, ManualTime())</code>。</div>
"""
}

func architectureBody(): String {
    let deps = """
foundation → core → runtime → patterns
runtime → cactor(门面) → streams
remote / persistence → cluster → distribution / xstate
integration → tests / examples
macros 为独立宏模块，仅被 examples 使用
"""
    return """
<h2 id="deps">依赖方向</h2>
<p>仓库是 cjpm 多模块 workspace，依赖只能指向下层，不允许成环。新增 import 前先想清楚层次：</p>
${codeBlock(deps)}
<h2 id="modules">模块职责</h2>
<ul>
  <li><code class="inline">foundation</code>：队列、内存、序列化、网络、配置、DI、监控、断路器。</li>
  <li><code class="inline">core</code>：Actor、ActorRef、ActorSystem、Message、监督、类型化 Actor。</li>
  <li><code class="inline">runtime</code>：mailbox、dispatcher、guardian、registry、生命周期。</li>
  <li><code class="inline">patterns</code>：Ask、路由、背压。</li>
  <li><code class="inline">cactor</code>：对外统一门面（cactor / cactor.api / cactor.config）。</li>
  <li><code class="inline">streams</code>：流处理 DSL。</li>
  <li><code class="inline">remote</code>：TCP、可靠通道、远程 ask/watch、TLS。</li>
  <li><code class="inline">persistence</code>：日志、快照、类型化持久化。</li>
  <li><code class="inline">cluster</code>：成员协议、分片、单例、服务发现、分布式数据。</li>
  <li><code class="inline">testkit</code>：运行时探针、同步行为测试与故障测试工具。</li>
  <li><code class="inline">macros</code>：Actor DSL 宏。</li>
  <li><code class="inline">platform</code>：受监督执行、可睡眠会话、Durable Streams、MCP server 等平台原语。</li>
</ul>
<h2 id="gates">门禁如何守住分层</h2>
<p><code class="inline">tools/check_module_deps.py</code> 在 CI 里检查依赖方向与 stdx 白名单；<code class="inline">foundation / core / runtime / patterns / persistence</code> 保持零外部依赖，能力经接口注入（如 <code class="inline">TransportSecurity</code>）。</p>
<div class="notice">xstate 模块已冻结，新代码请用 <code class="inline">@StateMachine</code> 宏；计划在 12 个月后整体移除。</div>
"""
}
