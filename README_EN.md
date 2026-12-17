<div align="center">

<h1><img src="assets/logo-lockup.svg" alt="CActor" width="360" /></h1>

**A Cangjie actor runtime for concurrent applications and AI agents**

Each actor owns its state and handles one typed message at a time. Actors run concurrently, and a supervision tree handles failures.

[![Cangjie SDK 1.2.0](https://img.shields.io/badge/Cangjie-1.2.0-blue)](https://cangjie-lang.cn/)
[![Development version 1.3.0](https://img.shields.io/badge/version-1.3.0-orange)](CHANGELOG.md)
[![MIT license](https://img.shields.io/badge/license-MIT-green)](LICENSE)

[Overview](#what-cactor-is) · [Quick start](#quick-start) · [Component selection](#choose-components-by-use-case) · [Runtime semantics](#runtime-and-deployment-semantics) · [Examples](#examples) · [Documentation](#documentation) · [中文](README.md)

</div>

CActor supports stateful sessions, business entities, collaborating agents, work queues, and real-time pipelines. An actor owns a session or an entity. Its mailbox serializes message handling while the dispatcher lets many actors make progress concurrently. Agent applications can use these primitives for sessions, tool calls, and recovery while implementing model calls and orchestration in application code. See the [agent integration guide](docs/agent-integration.md).

## Project status

CActor is currently a **1.3.0 development release** and its public API is still evolving. During 1.x, entry points are only added; anything retired is marked `@Deprecated` first and removed in 2.0.0. Existing projects can consult the [1.3.0 migration guide](docs/MIGRATION.md) and [changelog](CHANGELOG.md).

## What CActor is

CActor is a Cangjie **actor runtime** plus a library of common concurrency and distribution primitives. It replaces "shared memory and locks" with "isolated state and messages": each actor owns private state, others can only post to its mailbox, an actor handles one message at a time, and failures go to its supervisor to restart, resume, stop, or escalate.

It is built from 15 cjpm modules, spanning in-process messaging through remoting, cluster sharding, event sourcing, and backpressured streams. An application can depend only on `cactor_core` for a few actors, then add `streams`, `remote`, `persistence`, `cluster`, and `platform` as needed.

CActor does not replace the language's coroutines or threads, and it does not embed business orchestration or model calls. It is an infrastructure layer: scheduling, isolation, fault handling, and location transparency belong to the runtime; what to do belongs to the application. Its design draws on Akka Typed, Apache Pekko, Orleans, and Proto.Actor; see [design references](#design-references).

### Four problems it carries

| Application concern | CActor's answer | Mechanism |
| --- | --- | --- |
| **State**: memory, sessions, intermediate tool results | Private context | State belongs to one actor; typed actors keep state by returning a new behavior, with no shared mutable fields |
| **Concurrency**: hundreds or thousands of sessions or entities progressing | Serial mailbox plus dispatcher | Each actor handles one message at a time, so no locks inside; the dispatcher advances many actors on a fixed thread pool |
| **Failure**: model timeouts, tool exceptions, process restarts | Supervision tree plus persistence | The parent applies Restart / Resume / Stop / Escalate; the persistence layer restores state after a restart |
| **Location**: from one process to many nodes | Location transparency | Local and remote refs share `tell` / `ask` / `watch`; add cluster membership, singleton, sharding, pub/sub, and CRDTs as needed |

### Design principles

- **Typed first.** A protocol is an `enum`, and exhaustive `match` finds unhandled messages at compile time; `TypedActorRef<T>` rejects wrong message types at compile time.
- **State is behavior.** Typed actors keep state by returning the next `TypedBehavior` instead of mutable fields, which is lock-free by construction.
- **Failures are explicit.** Supervision, backoff restarts, DeathWatch, and dead letters are observable; the classic default strategy matches Akka (stop on initialization failure / Kill / DeathPact, restart on other exceptions).
- **Location is transparent.** Local and remote share one ref type; serialization, reconnection, deduplication, and TLS are handled by the remoting layer.
- **Testable.** `BehaviorTestKit` asserts behavior synchronously, `ManualTime` injects a virtual clock, and `TestProbe` verifies messages in the real runtime.
- **Boundaries are stated.** Semantics and known limits live in [actor semantics](docs/zh/akka-semantics.md) and the [1.3.0 hardening plan](docs/plan/20261130.md); trade-offs are not hidden.

### When it fits, and when it does not

- **Good fit**: stateful sessions, business entities, collaborating agents, work queues, real-time data pipelines, and applications that must grow from one process to many nodes.
- **Use with care**: hard real-time or deterministic-latency workloads; CPU-bound computation that is not primarily message orchestration; teams that want the framework to make all business decisions. In those cases, CActor is only part of the solution.

### At a glance

| Item | Detail |
| --- | --- |
| Modules | 15 workspace modules; 12 library modules are published to the [Cangjie package registry](https://pkg.cangjie-lang.cn) |
| Examples | 127 example directories, 115 self-checked in CI, from first steps to multi-node failure recovery |
| Toolchain | Cangjie SDK 1.2.0 (`cjc` / `cjpm`), targeting Linux and macOS on x86_64 and Arm64 |
| License | [MIT](LICENSE) |

## Quick start

Install Cangjie SDK 1.2.0 (`cjc` and `cjpm`) and the stdx static libraries for your target. The workspace examples resolve Lou as a Git dependency. `tools/env.sh` looks for the SDK and stdx and accepts existing `CANGJIE_HOME` and `CANGJIE_STDX_PATH` settings. The script recognizes Linux and macOS targets on x86_64 and Arm64.

```bash
git clone https://gitcode.com/Cangjie-SIG/cactor.git
cd cactor
source tools/env.sh
cjpm build
./target/release/bin/cactor_examples.best01_hello_typed
```

The example prints `求和结果：42` (sum: 42) and `best01：通过` on success. See the [example source](modules/examples/src/best01_hello_typed/main.cj).

### Add CActor to your project

Run `cjpm init --name counter_demo --type=executable` in your application directory. Add the entries below to `[dependencies]` in `cjpm.toml` and replace `/path/to/cactor` with the absolute path to the checkout.

```toml
[dependencies]
cactor = { path = "/path/to/cactor/modules/cactor" }
cactor_core = { path = "/path/to/cactor/modules/core" }
```

To install from the [Cangjie package registry](https://pkg.cangjie-lang.cn), replace both path dependencies with the same version available in the registry. The repository's [publish script](tools/publish.sh) covers 12 library modules. `cactor_platform` is available in the source workspace. Applications that depend on `cactor_remote`, including transitively through `cactor_patterns` or `cactor_cluster`, need `CANGJIE_STDX_PATH` set to the target platform's `static/stdx` directory.

### Your first typed actor

Save the code as `src/main.cj` in your application and run `cjpm run`. `CounterCmd` defines the protocol. `Increment` returns a behavior that holds the updated count, and `GetCount` responds through a typed reply address. The example waits for the reply outside the actor and then shuts down the system.

```cangjie
package counter_demo

import cactor.api.CActorSystemFactory
import cactor_core.dsl.*
import cactor_core.typed.*

enum CounterCmd {
    | Increment
    | GetCount(TypedActorRef<Int64>)
}

func counter(count: Int64): TypedBehavior<CounterCmd> {
    TypedBehaviors.receive<CounterCmd>({ _, message =>
        match (message) {
            case CounterCmd.Increment => counter(count + 1)
            case CounterCmd.GetCount(replyTo) =>
                replyTo.tell(count)
                TypedBehaviors.same<CounterCmd>()
        }
    })
}

main() {
    let system = CActorSystemFactory.create("demo")
    try {
        let ref = system.typedActorOf<CounterCmd>(counter(0), "counter")
        ref.tell(CounterCmd.Increment)
        ref.tell(CounterCmd.Increment)
        let count = TypedAsk.ask<CounterCmd, Int64>(ref, { replyTo => CounterCmd.GetCount(replyTo) }, 3.seconds)
            .get(3.seconds)
        println(count) // 2
    } finally {
        system.terminate()
    }
}
```

## Capabilities

| Area | Entry points | Features |
| --- | --- | --- |
| Local concurrency and fault handling | `cactor`, `cactor_core.typed`, `cactor_runtime` | Typed and classic actors, children, DeathWatch, supervision with backoff, timers, stash, bounded mailboxes |
| Patterns and DSL | `cactor_patterns`, `cactor_macros`, `cactor_core.dsl` | Routing, at-least-once delivery pattern, `@actor`, `@Message`, `@StateMachine`, duration literals, `<<` |
| Remoting and clustering | `cactor_remote`, `cactor_cluster` | TCP, remote ask and watch, reliable channels, gossip, split-brain resolution, singleton, sharding, Grains, distributed pub/sub, CRDT Replicator |
| Persistence | `cactor_persistence` | File event journal and snapshots, event sourcing, durable state, queries, projections, storage plugin interfaces |
| Streams | `cactor_streams`, `cactor_cluster.streamref` | `Source` / `Flow` / `Sink`, backpressure, fan-out and zip, cross-node `StreamRefs` |
| Agent platform primitives | `cactor_platform` | Session addressing and sleep, supervised calls, durable streams, edge routing, MCP tools and authorization |
| Testing and observability | `cactor_testkit`, `cactor_foundation`, cluster and runtime metrics | `BehaviorTestKit`, `TestProbe`, `ManualTime`, structured logs, Prometheus text metrics, trace context |

The experimental `cactor_cstate` module is frozen. Use [`@StateMachine`](docs/dsl.md) or typed behaviors for new state machines.

## Choose components by use case

| Application need | Start with | Decide up front |
| --- | --- | --- |
| Own sessions or entities in one process | `TypedBehaviors.setup`, `ctx.actorOf`, `Receptionist` | How callers address actors and handle termination |
| Restore current state or replay history after restart | `DurableStateBehavior`, `EventSourcedBehavior`, `ReadJournal` | Whether to store state or events, and which effects can be retried using business IDs |
| Address entities by ID across nodes | `ClusterSharding`, `Grains`, `ClusterSingleton` | When to passivate entities, where to store state, and how handover works after a partition |
| Stream model output to clients | `Source` / `Flow` / `Sink`, `StreamRefs` | How slow consumers apply backpressure and how a client disconnect cancels upstream work |
| Add session and tool primitives to an agent host | `SessionRegistry`, `SupervisedCall`, `DurableStreamRegistry` | Who owns session routing, timeouts, cancellation, and replay after reconnect |

## Runtime and deployment semantics

- **Concurrency and failure.** Each actor handles one message at a time. A blocking operation on the shared dispatcher occupies a worker thread. Use `ctx.ask` or `pipeToSelf` to receive asynchronous results inside actors and call `.get(...)` outside them. Ask cancellation or timeout ends the wait, and the actor may still process the request. Application behavior or persistence determines how to recover in-memory state. See [actor semantics](docs/zh/akka-semantics.md).
- **Delivery and recovery.** Plain `tell` uses at-most-once delivery. Remote `tellReliable` sequences, acknowledges, retransmits, and deduplicates accepted messages within configured capacity and retry limits. Unacknowledged messages can be delivered again after the receiver restarts, so use stable identifiers to make business effects idempotent. Cross-process file storage and recovery conditions depend on the store implementation. See the [remoting implementation](modules/remote/src/remoting.cj) and [deployment guide](docs/en/DEPLOYMENT.md).
- **Clustering and transport.** The 1.3.0 default is `KeepMajority`, which makes a split-brain decision after the reachability view stays stable for seven seconds. Enable HMAC handshakes and TLS 1.3 mutual authentication explicitly. The built-in MCP HTTP endpoint supports authorization, a request body limit, and optional rate limiting. Hosts that embed `handle` provide their own authorization. See the [security guide](docs/en/SECURITY.md) and [hardening plan](docs/plan/20261130.md).

- **Shared storage.** `FileDurableStateStore` uses a cross-process file lock by default to protect revision checks and state replacement. `DurableStreamRegistry` serializes writes within one registry. When multiple registries or processes share storage, use conditional writes from the store or enforce a single writer in the application. See the [file durable state implementation](modules/persistence/src/durable_state.cj) and [durable stream implementation](modules/platform/src/durable/durable_stream.cj).

## Architecture

Applications create an actor system through the facade. Messages enter runtime mailboxes, and dispatchers run the receiving behavior. Typed protocols and behaviors live in `core`, where applications can test behavior in isolation.

```text
CActorSystemFactory → typedActorOf → TypedActorRef
                                          │ tell / ask
                                          ▼
                               Mailbox → Dispatcher → Behavior
```

The workspace has 15 modules. `foundation` supplies queues, configuration, logging, and serialization. `core` defines actors and messages. `runtime` implements mailboxes, dispatchers, and lifecycle management. `cactor` provides the application entry point. Applications can compose `patterns`, `streams`, `remote`, `persistence`, `cluster`, `platform`, and `cstate` as needed. `macros` and `testkit` support DSL and tests respectively, and `examples` and `tests` exercise the library. See the [workspace manifest](cjpm.toml) and [dependency checker](tools/check_module_deps.py) for the dependency rules.

| Module | Package | Responsibility |
| --- | --- | --- |
| foundation | `cactor_foundation` | Queues, configuration, logging, serialization, networking, DI, circuit breaker |
| core | `cactor_core` | Actors, ActorRef, messages, supervision, typed behaviors |
| runtime | `cactor_runtime` | Mailboxes, dispatchers, guardian, registry, lifecycle |
| patterns | `cactor_patterns` | Ask, routing, backpressure |
| cactor | `cactor` | Facade API (`cactor` / `cactor.api` / `cactor.config`) |
| macros | `cactor_macros` | `@actor`, `@Message`, `@StateMachine` |
| streams | `cactor_streams` | `Source` / `Flow` / `Sink`, `GraphDSL` fan-out and zip |
| remote | `cactor_remote` | TCP, reliable delivery, remote ask / watch, TLS |
| persistence | `cactor_persistence` | Event journal, snapshots, event sourcing, durable state, queries, projections |
| cluster | `cactor_cluster` | Membership, SBR, singleton, sharding, Grains, pub/sub, CRDTs, `StreamRefs` |
| testkit | `cactor_testkit` | `TestProbe`, `BehaviorTestKit`, `ManualTime`, fault injection |
| platform | `cactor_platform` | Session addressing and sleep, supervised calls, durable streams, edge, MCP, authorization |
| cstate | `cactor_cstate` | State machines (experimental, frozen) |
| tests | `cactor_tests` | Unit and integration tests |
| examples | `cactor_examples` | Tutorial and end-to-end application examples |

### Design references

| Project | Related CActor usage |
| --- | --- |
| Akka Typed | `TypedBehaviors`, typed ask, supervision, DeathWatch, and controllable time in tests. [Akka](https://github.com/akka/akka) · [Actor semantics](docs/zh/akka-semantics.md) |
| Apache Pekko | Applications compose separate runtime, persistence, and streams modules. [Apache Pekko](https://github.com/apache/pekko) · [Architecture](docs/en/architecture.md) |
| Microsoft Orleans | Call `Grains` by business ID with on-demand activation, idle deactivation, and storage hooks. [Orleans](https://learn.microsoft.com/en-us/dotnet/orleans/overview) · [Grain storage example](modules/examples/src/ex39_grain_storage/main.cj) |
| Proto.Actor | Use routers, remote references, and virtual actors to structure multi-node applications. [Proto.Actor for Go](https://github.com/asynkron/protoactor-go) · [Example comparison](docs/plan/20261117-porting-akka-protoactor.md) |

Use the table to find familiar programming models. Migrations follow CActor's API, wire protocol, and deployment semantics. See the repository's measurement records for benchmark results.

## Examples

After building, run `./target/release/bin/cactor_examples.<example>` from the repository root. The [example index](modules/examples/src/README.md) lists build and CI coverage.

| Use case | Runnable example |
| --- | --- |
| Serialized sessions, concurrent tools, cancellation, and crash recovery | [ex01_agent_runtime](modules/examples/src/ex01_agent_runtime/main.cj) |
| Multi-agent retries, persistence, and streamed progress | [agent_orchestration_demo](modules/examples/src/agent_orchestration_demo/main.cj) |
| Cluster membership and sharded entities | [best09_cluster_sharding](modules/examples/src/best09_cluster_sharding/main.cj) |
| Virtual actor activation, deactivation, and recovery | [ex09_grains_cart](modules/examples/src/ex09_grains_cart/main.cj) |
| Bounded queue backpressure and SSE | [ex12_streams_sse](modules/examples/src/ex12_streams_sse/main.cj) |
| Persistent projections and recovery from a checkpoint | [ex37_projection](modules/examples/src/ex37_projection/main.cj) |
| Mounting an MCP tool server in Lou | [ex64_mcp_lou](modules/examples/src/ex64_mcp_lou/main.cj) |

### From one process to a cluster

After the quick-start build, run these commands from the repository root. The agent example uses a local service. The cluster script starts three separate processes on localhost, using the bundled test certificates and ports `25530`–`25532`.

```bash
source tools/env.sh
./target/release/bin/cactor_examples.agent_orchestration_demo
bash tools/cluster_demo.sh --tls
```

The agent example checks recovery from disk, retries, cancellation, and streamed progress. The cluster demo checks mTLS, sharded messaging, and member departure. Set `CLUSTER_DEMO_PORT` to choose another range of consecutive ports. See the [crash failover script](tools/cluster_crash_demo.sh) and [network fault script](tools/cluster_chaos.sh) for more scenarios.

## Testing and benchmarks

```bash
source tools/env.sh
cjpm test
bash tools/ci.sh
```

The CI script builds the workspace, checks module dependencies and API snapshots, runs tests and self-checking examples, and exercises multi-process clusters, mTLS, process crashes, and network partitions. The [1.3.0 hardening record](docs/plan/20261130.md) reports a full v4 CI run with **1,169/1,169** tests passing.

Run `bash tools/ci.sh --bench` on an idle machine. When citing results, include the commit, hardware, compiler options, thread count, and measurement scope. Earlier Akka comparisons reflect the specific environments documented in the [performance guide](docs/en/performance.md) and [historical measurements](docs/plan/20261028-performance.md).

## Documentation

| Task | Resources |
| --- | --- |
| Learn actors and write behaviors | [Getting started](docs/en/getting-started.md) · [API reference](docs/en/api-reference.md) · [DSL](docs/dsl.md) |
| Deploy a cluster or integrate with an agent runtime | [Architecture](docs/en/architecture.md) · [Deployment](docs/en/DEPLOYMENT.md) · [Agent integration](docs/agent-integration.md) |
| Upgrade, contribute, or release | [Migration guide](docs/MIGRATION.md) · [Contributing](CONTRIBUTING.md) · [Release guide](docs/RELEASE.md) |
| Follow development | [Changelog](CHANGELOG.md) · [Roadmap](ROADMAP.md) · [English documentation index](docs/en/README.md) |

Issues and pull requests for code, examples, and documentation are welcome. Run the CI script before submitting changes, and update the docs and changelog for public API changes. CActor is available under the [MIT license](LICENSE).
