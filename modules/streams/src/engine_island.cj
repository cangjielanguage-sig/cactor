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

// ========== 岛 ==========

/** 岛 Actor 的协议 */
enum IslandCmd {
    | Start
    | Exec(() -> Unit)
    | Resume
}

class IslandRefBox {
    let ref: TypedActorRef<IslandCmd>

    init(ref: TypedActorRef<IslandCmd>) {
        this.ref = ref
    }
}

/**
 * 一个融合执行单元：一组阶段 + 事件队列 + 承载它的 Actor。
 */
class Island {
    let materializer: Materializer
    let name: String
    private let refBox = AtomicOptionReference<IslandRefBox>()
    private let pendingLock = Mutex()
    private let pending = ArrayList<IslandCmd>()
    let finishedFlag = AtomicBool(false)
    private var started = false
    private var resumeScheduled = false
    private let events = ArrayDeque<StreamEvent>()
    private let logics = HashMap<Int64, StageLogic>()
    private var nextLogicId: Int64 = 0
    private let limit: Int64

    init(materializer: Materializer, name: String) {
        this.materializer = materializer
        this.name = name
        this.limit = materializer.settings.syncProcessingLimit
    }

    // ---------- 物化期（单线程） ----------

    func register(logic: StageLogic): Unit {
        nextLogicId++
        logic.id = nextLogicId
        logics[logic.id] = logic
        if (started) {
            // 运行中加入的子流阶段：立即启动
            runPreStart(logic)
        }
    }

    /** 绑定承载 Actor，并把绑定前投递的命令补发出去 */
    func attach(ref: TypedActorRef<IslandCmd>): Unit {
        let queued = synchronized(pendingLock) {
            refBox.store(IslandRefBox(ref))
            let copy = pending.toArray()
            pending.clear()
            copy
        }
        for (cmd in queued) {
            ref.tell(cmd)
        }
    }

    func behavior(): TypedBehavior<IslandCmd> {
        let island = this
        TypedBehaviors.receive<IslandCmd>({ _, cmd =>
            island.handle(cmd)
            if (island.isFinished()) {
                TypedBehaviors.stopped<IslandCmd>()
            } else {
                TypedBehaviors.same<IslandCmd>()
            }
        }).receiveSignal({ _, signal =>
            if (signal is PostStop) {
                island.abort(AbruptStageTerminationException("流的岛 ${island.name} 在阶段结束前被终止"))
            }
            TypedBehaviors.same<IslandCmd>()
        })
    }

    // ---------- 任意线程 ----------

    /** 投递到岛内执行；岛已结束返回 false（调用方据此走降级路径） */
    func invokeAsync(f: () -> Unit): Bool {
        if (finishedFlag.load()) {
            return false
        }
        send(IslandCmd.Exec(f))
        true
    }

    func send(cmd: IslandCmd): Unit {
        match (refBox.load()) {
            case Some(box) => box.ref.tell(cmd)
            case None =>
                let direct = synchronized(pendingLock) {
                    match (refBox.load()) {
                        case Some(box) => Some(box)
                        case None =>
                            pending.add(cmd)
                            None<IslandRefBox>
                    }
                }
                if (let Some(box) <- direct) {
                    box.ref.tell(cmd)
                }
        }
    }

    func isFinished(): Bool {
        finishedFlag.load()
    }

    // ---------- 岛线程 ----------

    func handle(cmd: IslandCmd): Unit {
        if (finishedFlag.load()) {
            return
        }
        ensureStarted()
        match (cmd) {
            case Start => ()
            case Exec(f) =>
                try {
                    f()
                } catch (_: Exception) {
                    // f 自带阶段级的异常处理（asyncCallback）；这里只防止岛 Actor 被意外打断
                }
            case Resume => resumeScheduled = false
        }
        drain()
    }

    private func ensureStarted(): Unit {
        if (started) {
            return
        }
        started = true
        // 按登记顺序（源 → 汇）启动；preStart 里只会排事件，不会直接回调其他阶段
        let initial = logics.values().toArray()
        sortById(initial)
        for (logic in initial) {
            runPreStart(logic)
        }
    }

    private func sortById(arr: Array<StageLogic>): Unit {
        // 插入排序：一个岛里的阶段数很少
        var i = 1
        while (i < arr.size) {
            let x = arr[i]
            var j = i - 1
            while (j >= 0 && arr[j].id > x.id) {
                arr[j + 1] = arr[j]
                j--
            }
            arr[j + 1] = x
            i++
        }
    }

    private func runPreStart(logic: StageLogic): Unit {
        if (logic.finished) {
            return
        }
        try {
            logic.preStart()
        } catch (e: Exception) {
            logic.failStage(e)
        }
    }

    func enqueue(conn: ConnBase, kind: Int64): Unit {
        events.addLast(StreamEvent(conn, kind))
    }

    private func drain(): Unit {
        var n: Int64 = 0
        while (n < limit) {
            match (events.removeFirst()) {
                case Some(ev) =>
                    dispatch(ev)
                    n++
                case None => break
            }
        }
        if (!events.isEmpty()) {
            // 让出 Actor：其他消息（取消、kill switch）可以插进来
            if (!resumeScheduled) {
                resumeScheduled = true
                send(IslandCmd.Resume)
            }
        } else if (logics.isEmpty()) {
            finishedFlag.store(true)
        }
    }

    private func dispatch(ev: StreamEvent): Unit {
        let c = ev.conn
        let toIn = ev.kind == EV_PUSH || ev.kind == EV_COMPLETE || ev.kind == EV_FAIL
        let owner = if (toIn) { c.inOwner } else { c.outOwner }
        let logic = match (owner) {
            case Some(l) => l
            case None => return
        }
        if (logic.finished) {
            return
        }
        try {
            if (ev.kind == EV_PUSH) {
                if (!c.downClosed) { c.inHandler.getOrThrow().onPush() }
            } else if (ev.kind == EV_PULL) {
                if (!c.upClosed && !c.downClosed) { c.outHandler.getOrThrow().onPull() }
            } else if (ev.kind == EV_COMPLETE) {
                if (!c.downClosed) { c.inHandler.getOrThrow().onUpstreamFinish() }
            } else if (ev.kind == EV_FAIL) {
                if (!c.downClosed) {
                    c.inHandler.getOrThrow().onUpstreamFailure(c.failure.getOrThrow())
                }
            } else if (ev.kind == EV_CANCEL) {
                c.outHandler.getOrThrow().onDownstreamFinish()
            }
        } catch (e: Exception) {
            logic.failStage(e)
        }
    }

    func stageFinished(logic: StageLogic): Unit {
        logics.remove(logic.id)
    }

    /** 承载 Actor 停止：结束所有仍在运行的阶段 */
    func abort(cause: Exception): Unit {
        if (finishedFlag.load() && logics.isEmpty()) {
            return
        }
        let remaining = logics.values().toArray()
        for (logic in remaining) {
            if (!logic.finished) {
                try {
                    logic.onAbort(cause)
                } catch (_: Exception) {}
                logic.failStage(cause)
            }
        }
        events.clear()
        finishedFlag.store(true)
    }
}

