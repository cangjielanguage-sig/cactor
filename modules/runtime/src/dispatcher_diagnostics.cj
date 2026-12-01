/*
 * CActor Runtime - 默认调度器诊断（E39）
 *
 * 饥饿检测：某个工作线程卡在同一次 Actor 运行里超过 CACTOR_STARVATION_WARN_MS（默认 1000，0 关闭）时，
 * 运行时告警一次并点名占住线程的 Actor。这里把计数与最近一次点名公开给监控与测试
 * （Prometheus 指标 cactor_dispatcher_starvation_warnings_total 是同一个计数）。
 */
package cactor_runtime

import cactor_runtime.guardian.{ActorCellDispatcher, RunDurationMetrics, BacklogMonitor}

public struct DispatcherDiagnostics {
    /** 饥饿告警次数（进程内累计） */
    public static func starvationWarnings(): Int64 {
        ActorCellDispatcher.starvationWarningCount()
    }

    /** 最近一次饥饿告警点名的 Actor 路径 */
    public static func lastStarvationPath(): Option<String> {
        ActorCellDispatcher.lastStarvationPath()
    }

    /** 默认（亲和）调度器的工作线程数 */
    public static func affinityWorkerCount(): Int64 {
        ActorCellDispatcher.getWorkerCount()
    }

    /** ThreadPerActor 调度器当前存活的专属线程数 */
    public static func threadPerActorThreads(): Int64 {
        ActorCellDispatcher.getThreadPerActorThreadCount()
    }

    /** ThreadPerActor 调度器累计创建 / 回收的线程数 */
    public static func threadPerActorCreated(): Int64 {
        ActorCellDispatcher.getThreadPerActorCreatedCount()
    }

    public static func threadPerActorReaped(): Int64 {
        ActorCellDispatcher.getThreadPerActorReapedCount()
    }

    /** Cell 终止时立即归还的专属线程槽次数（G1-10） */
    public static func threadPerActorReleased(): Int64 {
        ActorCellDispatcher.getThreadPerActorReleasedCount()
    }

    /** ThreadPerActor 达到线程上限、回退到共享亲和池的次数（G1-10） */
    public static func threadPerActorFallbacks(): Int64 {
        ActorCellDispatcher.getThreadPerActorFallbackCount()
    }

    /** 调整 ThreadPerActor 的空闲回收阈值（毫秒，0 = 不回收）；测试与调优用 */
    public static func setThreadPerActorIdleMillis(ms: Int64): Unit {
        ActorCellDispatcher.setThreadPerActorIdleMillis(ms)
    }

    /** 调整 ThreadPerActor 的线程总数上限；测试与调优用（默认取 CACTOR_THREAD_PER_ACTOR_MAX） */
    public static func setThreadPerActorMax(n: Int64): Unit {
        ActorCellDispatcher.setThreadPerActorMax(n)
    }

    /**
     * 安装/清除停止排空竞态注入钩子（G2-7，仅测试使用）。
     * 钩子在无界邮箱入队持锁、读完 TERM_BIT=0 之后调用一次；None 关闭（生产默认）。
     */
    public static func setStopRaceHook(hook: Option<() -> Unit>): Unit {
        ActorCellDispatcher.setStopRaceHook(hook)
    }

    /** 指定调度模式的累计 Actor 运行次数（A1b 直方图） */
    public static func runCount(mode: String): Int64 {
        RunDurationMetrics.runCount(mode)
    }

    /** 直方图的 Prometheus 文本（A1b） */
    public static func runDurationPrometheus(): String {
        RunDurationMetrics.prometheusText()
    }

    /** 邮箱积压超阈值的告警次数（C5，进程内累计；只告警不丢弃） */
    public static func backlogWarnings(): Int64 {
        BacklogMonitor.warningCount()
    }

    /** 调整积压告警阈值（毫秒，0 关闭）；测试与调优用，生产用 CACTOR_MAILBOX_BACKLOG_WARN_SECONDS */
    public static func setBacklogWarnMillis(ms: Int64): Unit {
        BacklogMonitor.configure(ms)
    }

    /** 恢复为环境变量/默认值（测试收尾用） */
    public static func resetBacklogWarnThreshold(): Unit {
        BacklogMonitor.reset()
    }
}
