/*
 * CActor Streams - 执行引擎（P2-20 拆分文件）
 *
 * 原 engine.cj（1101 行）按分区注释拆为同包多个文件，公开 API 不变：
 * - engine.cj           连接（Conn / ConnBase / StreamEvent）与阶段逻辑基座
 * - engine_junction.cj  多出口 junction（broadcast / partitionBy / balance / zip）
 * - engine_island.cj    岛（island）解释器
 * - engine_graph.cj     图构建器（GraphBuilder）
 */
package cactor_streams
import std.collection.*
import std.sync.*
import std.time.*
import cactor_core.typed.*
import cactor_streams.reactive.*

// ========== 图构建器 ==========

/**
 * 一次物化的构建上下文：把蓝图里的阶段实例化到岛里，遇到 async 边界时开新岛。
 */
class GraphBuilder {
    let materializer: Materializer
    var current: Island
    /** 本次构建新建、尚未启动的岛 */
    let newIslands = ArrayList<Island>()
    private let deciders = ArrayList<Decider>()

    init(materializer: Materializer, first: Island, firstIsNew: Bool) {
        this.materializer = materializer
        this.current = first
        if (firstIsNew) {
            newIslands.add(first)
        }
    }

    func add(logic: StageLogic): Unit {
        logic.wire()
        current.register(logic)
    }

    /** 当前生效的流内监督策略（最内层的 withSupervision 优先） */
    func decider(): Decider {
        if (deciders.isEmpty()) {
            StreamSupervision.stoppingDecider
        } else {
            deciders[deciders.size - 1]
        }
    }

    func pushDecider(d: Decider): Unit {
        deciders.add(d)
    }

    func popDecider(): Unit {
        deciders.remove(at: deciders.size - 1)
    }

    /**
     * 异步边界：conn 之前的阶段留在当前岛，之后的阶段放进新岛。
     * 两侧用 Reactive Streams 的发布者 / 订阅者连接，按 bufferSize 批量请求（信用制）。
     */
    func asyncBoundary<T>(conn: Conn<T>, bufferSize: Int64): Conn<T> {
        let next = materializer.newIsland()
        newIslands.add(next)
        asyncBoundaryInto<T>(conn, bufferSize, next)
    }

    /** 同上，但下游侧放进已有的岛 target（子流的出口要回到父阶段所在的岛） */
    func asyncBoundaryInto<T>(conn: Conn<T>, bufferSize: Int64, target: Island): Conn<T> {
        let upstream = PublisherSinkLogic<T>(current, conn, None<Subscriber<T>>)
        add(upstream)
        current = target
        let downstream = SubscriberSourceLogic<T>(current, bufferSize, Some<Publisher<T>>(upstream.publisher))
        add(downstream)
        downstream.outlet
    }
}
