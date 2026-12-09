/*
 * CActor Core.Message - 进程级死信 sink 注册点（P1-17）
 *
 * 分层背景：remote（L2）与 runtime（L2）同层、不能互相依赖，remote 又拿不到 ActorSystem。
 * 独立使用 remote（不启动 cluster）时，可靠消息被放弃此前只能靠日志/计数器发现。
 * 这里用一个无状态的进程级注册点做桥：
 *   - runtime 启动时把本系统的 `publishDeadLetter` 注册进来，关闭时注销；
 *   - remote 在没有任何 onDropped 监听者时，若已注册 sink，就把被放弃的消息交给它（进入系统死信）；
 *     没有 sink 时保留原有的限速 WARN。
 *
 * 多个系统并存时取"最近注册"的一个（栈式）；注销按 token 精确移除，避免误删其他系统的 sink。
 * 单进程通常只跑一个运行时，因此默认语义是"丢消息进入本系统的死信"。
 */
package cactor_core.message

import std.collection.*
import std.sync.*

public class ProcessDeadLetterSink {
    private static let lock: Mutex = Mutex()
    private static let sinks: ArrayList<(Int64, (Message, String) -> Unit)> = ArrayList<(Int64, (Message, String) -> Unit)>()
    private static var seq: Int64 = 0

    /** 注册 sink，返回注销 token */
    public static func register(sink: (Message, String) -> Unit): Int64 {
        synchronized(lock) {
            seq++
            let token = seq
            sinks.add((token, sink))
            token
        }
    }

    /** 注销指定 token 的 sink（幂等；token 不存在时无副作用） */
    public static func unregister(token: Int64): Unit {
        synchronized(lock) {
            sinks.removeIf({ entry: (Int64, (Message, String) -> Unit) => entry[0] == token })
        }
    }

    /** 当前生效的 sink（最近注册的一个）；没有注册返回 None */
    public static func current(): Option<(Message, String) -> Unit> {
        synchronized(lock) {
            if (sinks.isEmpty()) {
                None<(Message, String) -> Unit>
            } else {
                Some<(Message, String) -> Unit>(sinks[sinks.size - 1][1])
            }
        }
    }

    /**
     * 投递到当前 sink，返回是否已交付（没有注册时为 false）。
     * sink 内部异常被吞掉：死信处理失败不能反过来打断投递线程/远程层。
     */
    public static func publish(message: Message, path: String): Bool {
        match (current()) {
            case Some(sink) =>
                try {
                    sink(message, path)
                } catch (_: Exception) {
                    // 死信 sink 自身失败不应影响调用方；日志由 sink 侧负责
                }
                true
            case None => false
        }
    }

    /** 清空全部注册（仅测试用：进程级状态会跨用例残留） */
    public static func reset(): Unit {
        synchronized(lock) {
            sinks.clear()
        }
    }
}
