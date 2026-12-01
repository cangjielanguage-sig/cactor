<div align="center">

<img src="assets/logo.svg" alt="CActor logo" width="150" />

# CActor

**An actor model library for Cangjie · the runtime layer for AI agents**

It carries an agent's state, concurrency, failures and location: private context, serial mailboxes, supervision trees, location transparency.<br/>
It is DSL-first: enums are protocols, `@actorReceive` generates dispatch at compile time, `100.millis` and `<<` shorten timeouts and sends.<br/>
Agents describe *what* to do; CActor handles scheduling, isolation and fault tolerance.

[![Cangjie](https://img.shields.io/badge/Cangjie-1.2.0-blue.svg)](https://cangjie-lang.cn/)
[![Version](https://img.shields.io/badge/version-1.3.0-orange.svg)](CHANGELOG.md)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

English | [中文](README.md)

</div>

> **Status: early development (1.3.0).** APIs may still change, and the project is not yet recommended for production use. See [Current Limitations](#current-limitations) for known issues and the [Roadmap](#roadmap) for what comes next.

---

## Contents

- [Overview](#overview)
- [Features](#features)
- [Getting Started](#getting-started)
- [Using CActor in Your Project](#using-cactor-in-your-project)
- [Usage Examples](#usage-examples)
- [Core Concepts](#core-concepts)
- [Architecture](#architecture)
- [Example Programs](#example-programs)
- [Testing](#testing)
- [Current Limitations](#current-limitations)
- [Roadmap](#roadmap)
- [Documentation](#documentation)
- [Contributing](#contributing)
- [License](#license)

---

## Overview

CActor is an actor model library for Cangjie, positioned as **the runtime layer for AI agents**. An agent needs its own state, has to work alongside many other agents, must recover when a model call times out or a tool fails, and should scale from one process to many machines. These are exactly the four problems the actor model addresses:

| What an agent needs | What CActor provides | How |
|---|---|---|
| **State**: memory, conversations, intermediate tool results | Private context | State belongs to one actor; others can only send it messages. Typed actors keep state by returning a new behavior |
| **Concurrency**: hundreds or thousands of agents at once | Serial mailboxes | Each actor handles one message at a time, so no locks inside; the dispatcher runs many actors on a fixed thread pool (measured with one million actors) |
| **Failure**: model timeouts, tool exceptions | Supervision trees | Failures go to the parent, which restarts / resumes / stops / escalates; `watch` reports other agents stopping; backpressure strategies for bounded mailboxes |
| **Location**: from one process to many nodes | Location transparency | Local and remote refs share `tell` / `ask` / `watch`; reliable delivery; cluster membership, singleton, sharding, pub/sub, CRDT replication |

CActor is also **DSL-first**, using Cangjie language features so agent code only describes *what* to do:

- **Enums are protocols**: a typed actor's protocol is an `enum`, and exhaustive `match` catches unhandled messages at compile time
- **`@actorReceive`**: generates a type-dispatching `receive` from `onXxx(msg: T, ctx)` methods at compile time, and rejects two handlers for the same type
- **`100.millis`, `3.seconds`** duration literals; **`ref << a << b`** chained sends
- **Declarative behaviors and workflows**: `TypedBehaviors` (`setup` / `receive` / `supervise` / `withTimers` / `withStash` / `intercept` ...) for actor behavior, Streams for data pipelines, XState-style state machines for workflows (XState is experimental)

Agents describe *what* to do; scheduling, isolation and fault tolerance are left to CActor.

A minimal agent (complete and runnable):

```cangjie
import cactor.api.{CActorSystemFactory}
import cactor_core.typed.*
import cactor_core.dsl.*

// Protocol: the enum is the protocol
enum AgentCmd {
    | Ask(String, TypedActorRef<String>)   // question and reply address
    | Remember(String)
    | Reflect                               // periodic memory review
}

// Behavior: private context (memory) is kept by returning a new behavior, no locks
func agent(memory: Array<String>): TypedBehavior<AgentCmd> {
    TypedBehaviors.receive<AgentCmd>({ ctx, cmd =>
        match (cmd) {
            case AgentCmd.Ask(question, replyTo) =>
                replyTo << "got: ${question} (${memory.size} memories)"
                TypedBehaviors.same<AgentCmd>()
            case AgentCmd.Remember(fact) => agent(memory.concat([fact]))
            case AgentCmd.Reflect =>
                ctx.log().info("reviewing ${memory.size} memories")
                TypedBehaviors.same<AgentCmd>()
        }
    })
}

main() {
    let system = CActorSystemFactory.create("agents")
    // Timers + supervision: restart on failure, at most 3 times per minute
    let behavior = TypedBehaviors.withTimers<AgentCmd>({ timers =>
        timers.startTimerAtFixedRate("reflect", AgentCmd.Reflect, 30.seconds)
        agent([])
    })
    let assistant = system.typedActorOf<AgentCmd>(
        TypedBehaviors.supervise(behavior).onFailure(TypedSupervisorStrategy.restart().withLimit(3, 1.minutes)),
        "assistant")
    assistant << AgentCmd.Remember("prefers English") << AgentCmd.Remember("timezone UTC+8")
    let answer = TypedAsk.ask<AgentCmd, String>(assistant, { r => AgentCmd.Ask("today's plan?", r) }, 3.seconds)
        .get(3.seconds)
    println(answer)   // got: today's plan? (2 memories)
    system.terminate()
}
```

---

## Features

| Area | What it covers | Status |
|------|----------------|--------|
| Actor basics | Actor / ActorRef / ActorSystem, lifecycle hooks, children, `watch`, `become`, timers, stash, receive timeout, lookup by path, dead letters | Usable |
| Typed actors | `TypedBehaviors`, `TypedActorRef`, ask from actors, `messageAdapter`, `pipeToSelf`, Receptionist, behavior interceptors, modeled after Akka Typed | Usable |
| Fault tolerance | Supervision trees (OneForOne / OneForAll / Escalate / exponential-backoff restart in both classic and typed APIs), DeathPact, circuit breaker; default strategy matches Akka (initialization failure / Kill / DeathPact stop) | Usable |
| Patterns | Ask, routing, bounded-mailbox backpressure (drop / fail / block) | Usable |
| DSL | Enum protocols, `@actorReceive`, duration literals, `<<` | Usable |
| Testing | `TestProbe`, `BehaviorTestKit`, virtual clock `ManualTime` | Usable |
| Observability | Leveled and structured logging, MDC, JSON Lines, Prometheus metrics | Usable |
| Remoting | TCP transport, remote ask / watch, cross-node replies, reliable delivery, handshake authentication and quarantine, TLS 1.3 mutual authentication | Usable |
| Clustering | Gossip membership, split-brain resolver, Cluster Singleton, distributed pub/sub, cluster sharding (passivation, remember-entities), virtual actors (Grains), CRDTs and Replicator | Usable, verified with multi-node, network-partition and multi-process crash tests |
| Persistence | File event journal, snapshots, event-sourced actors, durable state (optimistic concurrency), persistence query, URI-selected store plugins | Usable |
| Streams | Backpressured streams (Reactive Streams, E60) | Available |
| State machines | XState-style state machines | Experimental |

---

## Getting Started

### Requirements

- Cangjie SDK 1.2.0 (including `cjc` and `cjpm`)
- Linux x86_64 (the only platform verified so far)

### Build from source

```bash
git clone https://atomgit.com/Cangjie-SIG/cactor.git
cd cactor

cjpm build
```

### Run an example

```bash
./target/release/bin/cactor_examples.hello_world_demo
```

---

## Using CActor in Your Project

CActor modules are currently referenced by local path. Add the following to your `cjpm.toml`:

```toml
[dependencies]
cactor          = { path = "/path/to/cactor/modules/cactor" }    # facade API
cactor_core     = { path = "/path/to/cactor/modules/core" }      # Actor, Message and other core types
cactor_patterns = { path = "/path/to/cactor/modules/patterns" }  # Ask and other patterns (optional)
```

Add other modules (such as `cactor_streams` or `cactor_xstate`) as needed; each lives at `modules/<name>`.

---

## Usage Examples

All three snippets below have been compiled and run in a standalone project using the dependency setup above.

### Classic actor

```cangjie
import cactor.api.{CActor}
import cactor_core.actor.{Actor}
import cactor_core.message.{Message, StringMessage, MessageResult}
import cactor_core.context.{ActorContext}

class HelloActor <: Actor {
    public prop name: String { get() { "HelloActor" } }
    public prop description: String { get() { "A simple greeting actor" } }

    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case msg: StringMessage =>
                println("Received: ${msg.getContent()}")
                MessageResult.Handled
            case _ => MessageResult.Unhandled
        }
    }
}

main(): Int64 {
    let system = CActor.system("hello-system")
    let actor = system.actorOf({ => HelloActor() }, "hello")
    actor.tell(StringMessage("Hello, CActor!"))   // prints: Received: Hello, CActor!
    system.terminate()
    return 0
}
```

### Typed actor

Message types are checked by the compiler, and state is updated by returning a new behavior instead of mutating fields.

```cangjie
import cactor.api.{CActorSystemFactory}
import cactor_core.typed.{TypedBehavior, TypedBehaviors}

enum CounterMsg {
    | Increment
    | Print
}

func counter(count: Int64): TypedBehavior<CounterMsg> {
    TypedBehaviors.receive<CounterMsg>({ ctx, msg =>
        match (msg) {
            case Increment => counter(count + 1)
            case Print =>
                println("count = ${count}")
                TypedBehaviors.same<CounterMsg>()
        }
    })
}

main(): Int64 {
    let system = CActorSystemFactory.create("typed-system")
    let ref = system.typedActorOf<CounterMsg>(counter(0), "counter")
    ref.tell(Increment)
    ref.tell(Increment)
    ref.tell(Print)                               // prints: count = 2
    system.terminate()
    return 0
}
```

### Ask (request-response)

```cangjie
import std.time.*
import cactor.api.{CActor}
import cactor_core.actor.{Actor}
import cactor_core.message.{Message, StringMessage, MessageResult}
import cactor_core.context.{ActorContext}
import cactor_core.dsl.{AskInbox}
import cactor_core.typed.{TypedAskTimeoutException}

// Classic ask: the AskInbox is the sender, the target just calls context.reply (typed: TypedAsk.ask / ctx.ask)
class EchoActor <: Actor {
    public prop name: String { get() { "EchoActor" } }
    public prop description: String { get() { "echoes ask requests" } }

    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case s: StringMessage => context.reply(StringMessage("echo: ${s.getContent()}"))
            case _ => return MessageResult.Unhandled
        }
        MessageResult.Handled
    }
}

main(): Int64 {
    let system = CActor.system("ask-system")
    let echo = system.actorOf({ => EchoActor() }, "echo")

    try {
        let reply = AskInbox.ask(echo, StringMessage("hi")).get(Duration.second * 3)
        match (reply) {
            case s: StringMessage => println("reply: ${s.getContent()}")   // prints: reply: echo: hi
            case _ => ()
        }
    } catch (e: TypedAskTimeoutException) {
        println("timed out: ${e.message}")
    }

    system.terminate()
    return 0
}
```

See [Example Programs](#example-programs) and the [API Reference](docs/en/api-reference.md) for more.

---

## Core Concepts

### Actor

An actor is the basic unit of concurrent computation. Each actor has:

- **Private state** that can only be changed through messages
- **A mailbox** that receives messages from other actors
- **Behavior** that defines how incoming messages are handled

```
┌─────────────────────────────────────────────────────────────┐
│                        Actor                                │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                      State                          │    │
│  │              messageCount: Int64                    │    │
│  └─────────────────────────────────────────────────────┘    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                     Mailbox                         │    │
│  │  [msg1] [msg2] [msg3] [msg4] ...                    │    │
│  └─────────────────────────────────────────────────────┘    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                     Behavior                        │    │
│  │           receive(message, context)                 │    │
│  │              → MessageResult                        │    │
│  └─────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

### Message results

`receive` returns a `MessageResult` that tells the runtime what happened to the message, for example `Handled`, `Unhandled`, or `Stop` (stop the actor after this message).

### Lifecycle

States are defined by `ActorLifecycleState`; the `preStart`, `postStop`, `preRestart` and `postRestart` hooks run at the corresponding transitions.

```
    ┌─────────┐
    │ Created │  ← actor instance created
    └────┬────┘
         │ preStart()
         ▼
    ┌─────────┐
    │Starting │  ← initializing
    └────┬────┘
         │
         ▼
    ┌─────────┐
    │ Running │  ← processing messages
    └────┬────┘
         │
    ┌────┴────┐
    │         │
 Stopped  Failed ← stopped or failed
    │         │
    │    preRestart()
    │         │
    └────┬────┘
         │
    Restarting
         │
         └──→ Running
```

### Supervision

When an actor fails, its supervision strategy decides what to do: `Resume` (ignore and continue), `Restart`, `Stop`, or `Escalate` (hand the failure to the parent). Built-in strategies include `OneForOneStrategy`, `OneForAllStrategy`, `EscalateStrategy` and the exponential-backoff `BackoffSupervisionStrategy(BackoffPolicy(...))` (returns `RestartAfter`; the actor stays suspended during the delay), all in `cactor_core.supervision`. Typed actors use `TypedSupervisorStrategy.restartWithBackoff(min, max, randomFactor)`; both share one backoff algorithm (jitter, automatic reset, restart limit).

---

## Architecture

The project is a cjpm workspace of 14 modules under `modules/`. Capabilities compose from lower layers upward; dependencies point downward. See the [package guide](docs/en/package-structure.md) for exact dependencies.

```text
foundation → core → runtime → cactor
                  → patterns
                  → remote → cluster
                  → persistence
cactor → streams / xstate / testkit
Standalone macros: macros; top-level consumers: tests / examples
```

| Module | Package | Responsibility |
|--------|---------|----------------|
| foundation | `cactor_foundation` | Queues, memory, serialization, networking, config, DI, monitoring, circuit breaker |
| core | `cactor_core` | Core abstractions: Actor, ActorRef, ActorSystem, Message, supervision, typed actors |
| runtime | `cactor_runtime` | Mailboxes, dispatchers, guardian, registry, lifecycle |
| patterns | `cactor_patterns` | Ask, routing, backpressure |
| cactor | `cactor` | Public facade API (`cactor`, `cactor.api`, `cactor.config`) |
| macros | `cactor_macros` | Actor DSL macros |
| streams | `cactor_streams` | Stream processing DSL |
| remote | `cactor_remote` | TCP, reliable delivery, remote ask/watch, TLS |
| persistence | `cactor_persistence` | Journals, snapshots, typed persistence |
| cluster | `cactor_cluster` | Membership, sharding, singleton, discovery, distributed data |
| testkit | `cactor_testkit` | Runtime probes, synchronous behavior tests, fault testing |
| xstate | `cactor_xstate` | State machines |
| tests | `cactor_tests` | Unit and integration tests |
| examples | `cactor_examples` | Example programs |

For more detail, see [Architecture](docs/en/architecture.md) and [Package and Module Structure](docs/en/package-structure.md).

---

## Example Programs

Examples live in [`modules/examples/src`](modules/examples/src). After building, each one is available as `target/release/bin/cactor_examples.<example-name>`.

| Example | Topic |
|---------|-------|
| [hello_world_demo](modules/examples/src/hello_world_demo/main.cj) | Creating actors and sending messages |
| [api_demo](modules/examples/src/api_demo/main.cj) | Public API usage |
| [ask_demo](modules/examples/src/ask_demo/main.cj) | Classic ask (`AskInbox.ask`): request-response, timeouts, replyTo style, concurrent asks from many threads, self-checking |
| [ask_pattern_demo](modules/examples/src/ask_pattern_demo/main.cj) | Legacy ask API (`Ask` / `AskPatternManager`, @Deprecated, removed in 2.0.0) |
| [typed_actor_demo](modules/examples/src/typed_actor_demo/main.cj) | Typed actor system |
| [advanced_mailbox_examples](modules/examples/src/advanced_mailbox_examples/main.cj) | Mailbox implementations |
| [advanced_dispatcher_examples](modules/examples/src/advanced_dispatcher_examples/main.cj) | Dispatcher implementations |
| [streams_demo](modules/examples/src/streams_demo/main.cj) | Backpressured streams |
| [xstate_demo](modules/examples/src/xstate_demo) | State machines (experimental) |
| [dsl_showcase](modules/examples/src/dsl_showcase/main.cj) | DSL and classic Actor examples side by side |
| [llm_http_demo](modules/examples/src/llm_http_demo/main.cj) | Local HTTP SSE, durable session recovery and continuation, cancellation during stalled reads |
| [agent_orchestration_demo](modules/examples/src/agent_orchestration_demo/main.cj) | Multi-Agent orchestration, retries, cancellation, persistence and streamed progress |
| [best09_cluster_sharding](modules/examples/src/best09_cluster_sharding/main.cj) | Cluster sharding: gossip membership + `ClusterSharding` routing to a single entity per id (3 nodes in one process, self-checking) |
| [persistence_demo](modules/examples/src/persistence_demo/main.cj) | Event sourcing (prototype) |

---

## Testing

```bash
cjpm test                           # run all tests
python3 tools/check_module_deps.py  # check module layering
```

The workspace currently has 366 test cases (`tools/ci.sh`), all passing on Cangjie 1.2.0. CI also runs the chat room, a 50,000-child scale test, a 20-second soak test, and two 3-process cluster checks (normal traffic and a `kill -9` crash). Besides supervision strategies, typed actors (behavior transforms, stash, timers) and mailboxes, they cover concurrency semantics (serial processing, concurrent create/stop, supervised restart), queue stress, TCP/UDP transport, remote end-to-end messaging, and file-based event journal and event-sourcing recovery.

Benchmark program: `./target/release/bin/cactor_examples.real_benchmark`. The [historical measurements from 2026-10-28](docs/plan/20261028-performance.md) (in Chinese) report 5.6–7.2 M msg/s for a single actor, ping-pong round-trip P50 around 2 µs, and 146–194 k msg/s for TCP over loopback on Linux / Xeon 8582C (32 logical CPUs), cjc 1.2.0, workspace `-O2`, and 8 dispatcher threads. Comparisons with Akka 2.6.21 / OpenJDK 17 apply to that report's scenarios and warm-up settings. Mailbox, scheduling, and remoting implementations have since changed; a current same-machine comparison on an idle host is still needed. See [ROADMAP §2.2](ROADMAP.md#22-历史性能记录) for later observations and their limitations.

---

## Current Limitations

The following issues are known and are being addressed according to the [development plan](docs/plan/20261028.md) and the [production hardening plan](docs/plan/20261130.md) (both in Chinese):

- **Platform MCP / HTTP endpoint**: with `McpServer(authGate: Some(gate))` wired to a `cactor_platform.auth.AuthGate`, HTTP requests must carry `Authorization: Bearer <token>`; a missing, malformed or expired token gets 401, and a token whose path or scope does not match gets 403. The request body limit defaults to 4MB (`maxBodyBytes`, constant `MCP_DEFAULT_MAX_BODY_BYTES`); larger bodies get 413. Without an authGate, `start` refuses to bind a non-loopback address unless you pass `allowUnauthenticatedNonLoopback: true`. The in-process `handle(path, body)` skips authentication and is only meant for embedding in a host that already authenticates. Rate limiting is now optional: pass a `cactor_platform.limit.RateLimiter(RateLimitPolicy(limit, windowMillis))` via `McpServer(rateLimiter: Some(...))` to apply a fixed-window limit per caller; over-limit requests get 429 with `Retry-After` (seconds). It is off by default (`None`), and `RateLimitPolicy` can also cap the number of tracked callers with `maxKeys`. Rate limiting only protects the entry point; for public exposure keep the endpoint behind a gateway.
- **Scheduling**: blocking inside `receive` on the default dispatcher occupies a worker thread and slows other actors using it. The fan-out comparison with Akka comes from the historical report; the current implementation needs a same-machine rerun.
- **Dedicated-thread dispatching**: with `DispatcherMode.ThreadPerActor` or `IsolationLevel.ThreadPerTask` (both use dedicated threads), terminating an actor immediately returns its dedicated thread slot instead of waiting for the idle timeout; the thread itself exits only after being idle longer than `CACTOR_THREAD_PER_ACTOR_IDLE_MS` (default 10 seconds, 0 = never). Dedicated threads are capped at `CACTOR_THREAD_PER_ACTOR_MAX` (default 1024); beyond that, new actors fall back to the shared pool and lose blocking isolation. Fallbacks are now counted and observable via `DispatcherDiagnostics.threadPerActorFallbacks()` and the Prometheus `cactor_thread_per_actor_fallbacks_total` counter, and logged as a rate-limited WARN every `CACTOR_THREAD_PER_ACTOR_FALLBACK_WARN_MS` (default 5000 ms) instead of silently; slots released on termination are counted by `threadPerActorReleased()` and `cactor_thread_per_actor_threads_released_total`.
- **Remoting**: TCP transport on `std.net`. Plain `tell` is at-most-once; `tellReliable` adds sequence numbers, acks, resends and de-duplication. Remote ask, cross-node replies and remote watch are supported. Message codecs are versioned for rolling upgrades (new code reads older versions; old nodes reject newer versions explicitly). Node-to-node authentication has two layers that can be combined: an HMAC handshake with a shared secret (`RemotingSettings.withSecureCookie`) and TLS 1.3 mutual authentication (`cactor_remote.RemoteTls`, built on stdx, configured with `RemotingSettings.withTls`; verified in CI by `tools/cluster_demo.sh --tls`). Neither is enabled by default; configure them for cross-host deployments.
- **Clustering**: `cactor_cluster.membership` provides gossip membership, a split-brain resolver (KeepMajority / KeepOldest / StaticQuorum), Cluster Singleton, distributed pub/sub and cluster sharding (idle passivation, remember-entities, and state recovery after handoff or a crash when combined with event sourcing); `cactor_cluster.ddata` provides CRDTs and a Replicator. All are covered by multi-node tests and multi-process checks (`tools/cluster_demo.sh`, `tools/cluster_crash_demo.sh`). The split-brain resolver uses a gossiped reachability table, so indirectly connected members in asymmetric partitions are downed; virtual actors (`Grains`, Orleans-style) activate on demand, keep a single activation, deactivate when idle and reactivate after a crash; the Replicator uses digest-based anti-entropy and ships only differing keys. The old prototype classes in the `cactor_cluster` root package (`SimpleClusterManager`, `ShardRegion`, ...) were removed in Nov 2026; use the `membership` APIs for sharding and routing. The default downing strategy is now `DowningStrategy.KeepMajority` (decided once the reachability view is stable for 7 seconds, `cluster.stable-after`, constant `DEFAULT_SBR_STABLE_AFTER`): after a partition persists for about 7 seconds, unreachable members on the minority side are downed so sharding and Singleton handover can proceed. Choose `KeepOldest` or `StaticQuorum` per environment (`ClusterSettings.fromConfig` accepts `cluster.downing` = `keep-majority` / `keep-oldest` / `static-quorum`). Explicit `DowningStrategy.NoDowning` keeps the old semantics: unreachable members stay "unreachable but Up", and shard acquisition/handoff and Singleton handover keep waiting until they recover or are downed manually; starting with NoDowning logs a WARN, and `Cluster.noDowningWarningEmitted()` reports whether it was emitted.
- **Macros**: `@actorReceive` and `@Message` (generates the message type name and a codec) work; most other DSL macros do not yet perform real expansion.
- **Logging**: library logging goes through a leveled logger (default WARN, written to stderr, adjustable with the `CACTOR_LOG_LEVEL` environment variable), but the repository still has multiple logging implementations; they have not been merged and are planned for consolidation in a later release.
- **Benchmark scope**: some early benchmarks measure synchronous function-call overhead. Before quoting results, check the timing window, whether messages were actually processed, compiler options, thread counts, and host load. Report microbenchmarks, live heap measurements, and end-to-end messaging results separately.

---

## Roadmap

See [ROADMAP.md](ROADMAP.md) (in Chinese) for the full roadmap. Release plan in brief:

- [x] **1.2.0**: Cangjie 1.2.0; multi-module workspace; core runtime with classic and typed actor semantics (supervision tree, watch, become, timers, stash, ...); remoting on std.net and file-based persistence; reproducible benchmarks
- [x] **1.2.1**: the 12 library modules published to the Cangjie central repository (`cactor_*` 1.2.1); fixed published artifacts carrying `[replace]` absolute paths
- [x] **1.3.0 Consolidation**: remove dead and duplicate code; converge config (LayeredConfig), ask (TypedAsk / AskInbox) and typed timers; a real JSON codec; API snapshots; large reduction of `sleep` in tests (see `docs/plan/20261130.md`; benchmark re-run on an idle machine still pending, full logger/config unification deferred to a later batch)
- [ ] **1.4.0 New API and HTTP**: `actorSystem {}` / `spawn` / `ask` entry points, `@Actor` / `@Message` macros, a Ktor-style HTTP server integrated with actors
- [x] **Delivered early (originally planned for 1.5.0)**: remote ask / watch, reliable delivery (`tellReliable`), TLS 1.3 mutual authentication (`RemoteTls`)
- [ ] **1.5.0 Performance**: native HTTP engine, fan-out improvements
- [ ] **1.6.0 Clustering and production readiness**: membership, singleton, split-brain resolution; HTTP client, WebSocket, production plugins
- [ ] **2.0.0**: sharding, a persistence plugin API, API freeze and publication to the central repository

---

## Documentation

| Document | Description |
|----------|-------------|
| [Quick Start](docs/en/QUICK_START.md) | Installation and a first program |
| [Getting Started](docs/en/getting-started.md) | Basic concepts and common usage |
| [Architecture](docs/en/architecture.md) | Layered design and key components |
| [Package and Module Structure](docs/en/package-structure.md) | Modules and their dependencies |
| [API Reference](docs/en/api-reference.md) | Main types and interfaces |
| [Performance Tuning Guide](docs/en/performance.md) | Compiler flags, runtime parameters, performance rules for actors, how to measure |
| [Documentation index](docs/en/README.md) | All English documents |
| [Changelog](CHANGELOG.md) | Release history |
| [Release guide](docs/RELEASE.md) | Version synchronization, API compatibility, CI, semver tags, and publishing (Chinese) |

Some documents are still being updated alongside the code and may not match the current implementation in every detail. When in doubt, the code is authoritative, and corrections are welcome.

---

## Contributing

Issues and pull requests are welcome, whether they fix bugs, add tests or improve documentation. Please read the [contributing guide](CONTRIBUTING.md) first, and make sure that:

```bash
cjpm build                          # the build succeeds
cjpm test                           # all tests pass
python3 tools/check_module_deps.py  # the layering check passes
```

New features should come with tests, and changes to the public API should update the documentation and the [Changelog](CHANGELOG.md).

---

## License

CActor is released under the [MIT License](LICENSE).

## Acknowledgements

- The [Cangjie programming language](https://cangjie-lang.cn/) team for the language and toolchain
- The [Akka](https://akka.io/) project, which inspired much of CActor's design
- Everyone who has contributed to this project
