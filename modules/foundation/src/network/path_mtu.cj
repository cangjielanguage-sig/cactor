/*
 * CActor Foundation.Network - 路径 MTU 探测（W09，计划 §7.2 第 3 条 / RFC 8899 DPLPMTUD）
 *
 * 诚实说明：本实现**不是 RFC 8899 DPLPMTUD**，也没做 PLPMTUD 的探测包序列。
 * 它做的是"回环可验证的路径 MTU 探测"：
 *   - 用真实 UDP 探测：向对端发指定长度的探测包，对端把**载荷长度**原样回显；
 *   - 只有长度与请求一致的回显才算成功（能检测截断：IP 分片后重组成功也算成功，
 *     所以本探测只能发现"硬丢弃"，不能识别"被 IP 分片"这一情形）；
 *   - 探测采用二分查找，成功则上调、失败则下调，收敛到"可用的最大载荷"；
 *   - 结果写进 MtuPolicy（见 mtu_policy.cj），上层按 min(协商值, 路径观测, 本地预算) 取用。
 *
 * 边界：
 *   - 没有做 DPLPMTUD 的"探测包序号/确认"体系，黑洞检测靠的是超时与失败计数，不是 RFC 8899 的计时器；
 *   - 没有 QUIC 的 MPATH/DF 位控制，依赖底层 IP 分片行为；
 *   - 探测占用真实网络，回环上探测结果反映的是本机链路，不是真实 WAN 路径。
 */
package cactor_foundation.network

import std.sync.*
import std.net.*
import std.time.*
import std.collection.*
import cactor_foundation.logging.{Logger, Logging}

let log_pmtu: Logger = Logging.logger("cactor_foundation.network.pmtu")

/** 一次探测的结果 */
public class PathMtuProbeResult {
    /** 探测成功的最大载荷（字节）；一个都没成功时为 0 */
    public let usablePayload: Int64
    /** 探测次数 */
    public let probes: Int64
    /** 失败次数 */
    public let failures: Int64
    /** 收敛耗时（毫秒） */
    public let elapsedMillis: Int64

    public init(usablePayload: Int64, probes: Int64, failures: Int64, elapsedMillis: Int64) {
        this.usablePayload = usablePayload
        this.probes = probes
        this.failures = failures
        this.elapsedMillis = elapsedMillis
    }

    public func toString(): String {
        "PathMtuProbeResult(usable=${usablePayload}, probes=${probes}, failures=${failures}, ${elapsedMillis}ms)"
    }
}

/**
 * 回显服务：对收到的 UDP 探测包原样回显载荷（长度即"路径能承载多少"的证据）。
 * 独立进程/独立 socket，绑定回环端口。
 */
public class PathMtuEchoServer {
    private let socket: UdpSocket
    private let local: NetworkAddress
    private let mutex = Mutex()
    private var reader: Option<Future<Unit>> = None
    private var running: Bool = false

    public init(bindAddress: NetworkAddress) {
        let s = UdpSocket(bindAt: IPSocketAddress(bindAddress.host, UInt16(bindAddress.port)))
        s.bind()
        this.socket = s
        match (s.localAddress as IPSocketAddress) {
            case Some(addr) => this.local = NetworkAddress(addr.address.toString(), Int32(addr.port))
            case None => this.local = bindAddress
        }
    }

    public func localAddress(): NetworkAddress {
        local
    }

    public func start(): Unit {
        let started = synchronized(mutex) {
            if (running) {
                false
            } else {
                running = true
                true
            }
        }
        if (!started) {
            return
        }
        reader = Some(spawn { echoLoop() })
    }

    public func stop(): Unit {
        let pending = synchronized(mutex) {
            if (!running) {
                None<Future<Unit>>
            } else {
                running = false
                reader
            }
        }
        closeQuietly({ => socket.close() })
        if (let Some(f) <- pending) {
            try {
                f.get()
            } catch (_: Exception) {
                ()
            }
        }
    }

    private func echoLoop(): Unit {
        let buffer = Array<UInt8>(64 * 1024, repeat: 0)
        while (true) {
            try {
                let (from, n) = socket.receiveFrom(buffer)
                if (!synchronized(mutex) { running }) {
                    return
                }
                // 原样回显：长度一致即证明整条路径承载了这么多字节
                socket.sendTo(from, buffer[0..n])
            } catch (e: Exception) {
                if (!synchronized(mutex) { running }) {
                    return
                }
                log_pmtu.debug("回显服务接收失败: ${e.message}")
            }
        }
    }
}

/**
 * 路径 MTU 探测器：用真实 UDP 探测确定"这条路径能承载的最大载荷"。
 */
public class PathMtuProber {
    private let socket: UdpSocket
    private let peer: NetworkAddress
    private let mutex = Mutex()
    private var running: Bool = false
    private var reader: Option<Future<Unit>> = None
    /** 已回显的长度集合（同一长度只认第一次） */
    private let echoed = HashSet<Int64>()
    private let pending = HashMap<Int64, MonoTime>()
    private var probeCounter: Int64 = 0

    public init(peer: NetworkAddress, bindAddress!: NetworkAddress = NetworkAddress("0.0.0.0", 0)) {
        let s = UdpSocket(bindAt: IPSocketAddress(bindAddress.host, UInt16(bindAddress.port)))
        s.bind()
        this.socket = s
        this.peer = peer
    }

    public func start(): Unit {
        let started = synchronized(mutex) {
            if (running) {
                false
            } else {
                running = true
                true
            }
        }
        if (!started) {
            return
        }
        reader = Some(spawn { receiveLoop() })
    }

    public func stop(): Unit {
        let pendingFuture = synchronized(mutex) {
            if (!running) {
                None<Future<Unit>>
            } else {
                running = false
                reader
            }
        }
        closeQuietly({ => socket.close() })
        if (let Some(f) <- pendingFuture) {
            try {
                f.get()
            } catch (_: Exception) {
                ()
            }
        }
    }

    private func receiveLoop(): Unit {
        let buffer = Array<UInt8>(64 * 1024, repeat: 0)
        while (true) {
            try {
                let (_, n) = socket.receiveFrom(buffer)
                if (!synchronized(mutex) { running }) {
                    return
                }
                synchronized(mutex) {
                    let len = Int64(n)
                    echoed.add(len)
                    pending.remove(len)
                }
            } catch (e: Exception) {
                if (!synchronized(mutex) { running }) {
                    return
                }
                log_pmtu.debug("探测回显接收失败: ${e.message}")
            }
        }
    }

    /**
     * 探测一次：发 size 字节，等待回显；超时视为失败。
     * 返回是否成功。
     */
    public func probe(size: Int64, timeout: Duration): Bool {
        if (size <= 0) {
            return false
        }
        synchronized(mutex) {
            if (echoed.contains(size)) {
                return true
            }
            probeCounter++
            pending[size] = MonoTime.now()
        }
        let payload = Array<UInt8>(size, repeat: 0x5A)
        try {
            socket.sendTo(IPSocketAddress(peer.host, UInt16(peer.port)), payload)
        } catch (e: Exception) {
            log_pmtu.debug("发送探测失败: ${e.message}")
            synchronized(mutex) { pending.remove(size) }
            return false
        }
        let deadline = MonoTime.now() + timeout
        while (MonoTime.now() < deadline) {
            if (synchronized(mutex) { echoed.contains(size) }) {
                return true
            }
            sleep(Duration.millisecond * 2)
        }
        synchronized(mutex) { pending.remove(size) }
        false
    }

    /**
     * 二分探测出这条路径可承载的最大载荷。
     *
     * @param low 已知可用的下限（例如 576）；探测不会低于它
     * @param high 试探上限
     * @param timeout 单次探测超时
     * @param maxProbes 最多探测次数（防止长时间占用）
     */
    public func discover(low: Int64, high: Int64, timeout: Duration, maxProbes!: Int64 = 12): PathMtuProbeResult {
        let start = MonoTime.now()
        var lo = low
        var hi = high
        var probes: Int64 = 0
        var failures: Int64 = 0
        while (probes < maxProbes && (hi - lo) > 1) {
            let mid = (lo + hi) / 2
            probes++
            if (probe(mid, timeout)) {
                lo = mid
            } else {
                failures++
                hi = mid
            }
        }
        PathMtuProbeResult(lo, probes, failures, (MonoTime.now() - start).toMilliseconds())
    }
}
