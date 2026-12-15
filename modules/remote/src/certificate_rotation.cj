/*
 * CActor Remote - 证书轮换策略（W09，计划 §10.3 "证书轮换有重叠期、撤销水位和到期拒绝"）
 *
 * 模型：
 *   - 当前证书 active 一直有效到被替换；轮换时设置 pending（新证书）并进入重叠期 [now, now+overlap)；
 *   - 重叠期内：出站仍可用旧证书（对端可能还不信任新证书），入站同时接受旧、新主体；
 *   - 重叠期结束后：出站切到新证书，入站只接受新主体（旧主体按"过期"拒绝）；
 *   - 撤销：revoke(subject) 立即把该主体列入拒绝集，并记录撤销水位（时间）。撤销优先于重叠期；
 *   - 到期：材料的 notAfter <= now 时拒绝使用/接受（plan：到期拒绝）。
 * 时间由调用方注入（测试用），生产传 DateTime.now 毫秒。
 *
 * 诚实说明：本策略决定"用哪份 RemoteTls、接受哪个主体"，TLS 握手本身仍是 stdx/OpenSSL 完成；
 * 未实现 CRL/OCSP 在线吊销查询，撤销是本地水位表。
 */
package cactor_remote

import std.collection.*
import std.sync.*
import std.time.*

/** 一份可轮换的证书材料：主体 + 已建好的 RemoteTls + 到期时刻（墙钟毫秒） */
public class CertificateMaterial {
    public let subject: String
    public let tls: RemoteTls
    public let notAfter: Int64

    public init(subject: String, tls: RemoteTls, notAfter: Int64) {
        this.subject = subject
        this.tls = tls
        this.notAfter = notAfter
    }

    public static func of(tls: RemoteTls, notAfter: Int64): CertificateMaterial {
        CertificateMaterial(tls.certificateSubject(), tls, notAfter)
    }
}

/** 轮换决策（诊断） */
public class RotationDecision <: ToString {
    public let outboundSubject: String
    public let acceptedSubjects: Array<String>
    public let inOverlap: Bool

    public init(outboundSubject: String, acceptedSubjects: Array<String>, inOverlap: Bool) {
        this.outboundSubject = outboundSubject
        this.acceptedSubjects = acceptedSubjects
        this.inOverlap = inOverlap
    }

    public func toString(): String {
        "Rotation(outbound=${outboundSubject}, accepts=${acceptedSubjects}, overlap=${inOverlap})"
    }
}

public class CertificateRotation {
    private let mutex = Mutex()
    private var active: CertificateMaterial
    private var pending: Option<CertificateMaterial> = None<CertificateMaterial>
    private var overlapEnd: Int64 = 0
    private let revoked = HashMap<String, Int64>()
    private var revokeWatermark: Int64 = 0
    private var rotations: Int64 = 0

    public init(active: CertificateMaterial) {
        this.active = active
    }

    /** 重叠期结束后是否已切换（或正在重叠期） */
    public func inOverlap(now: Int64): Bool {
        synchronized(mutex) { pending.isSome() && now < overlapEnd }
    }

    /**
     * 开始轮换：新证书在重叠期内与旧证书并存，重叠期结束后切换。
     * overlap 必须为正；到期时间必须晚于 now。
     */
    public func rotate(next: CertificateMaterial, now: Int64, overlap: Duration): Unit {
        if (overlap <= Duration.Zero) {
            throw IllegalArgumentException("证书重叠期必须为正：${overlap}")
        }
        if (next.notAfter <= now) {
            throw IllegalArgumentException("新证书已过期（notAfter ${next.notAfter} <= ${now}）")
        }
        synchronized(mutex) {
            pending = Some(next)
            overlapEnd = now + overlap.toMilliseconds()
            rotations++
        }
    }

    /** 撤销主体：立即拒绝，并推进撤销水位 */
    public func revoke(subject: String, at: Int64): Unit {
        synchronized(mutex) {
            revoked[subject] = at
            if (at > revokeWatermark) {
                revokeWatermark = at
            }
            // 撤销当前/待用材料后，若与 active 同主体则不能再出站
        }
    }

    public func revocationWatermark(): Int64 {
        synchronized(mutex) { revokeWatermark }
    }

    public func rotationCount(): Int64 {
        synchronized(mutex) { rotations }
    }

    /** 出站使用的材料：重叠期内用旧证书；重叠期结束切到新证书；旧材料过期则直接切新 */
    public func outboundMaterial(now: Int64): CertificateMaterial {
        synchronized(mutex) {
            match (pending) {
                case Some(next) =>
                    let activeExpired = active.notAfter <= now
                    if (now >= overlapEnd || activeExpired) {
                        if (next.notAfter <= now) {
                            throw IllegalStateException("新证书也已过期（notAfter ${next.notAfter}）")
                        }
                        return next
                    }
                    return active
                case None =>
                    if (active.notAfter <= now) {
                        throw IllegalStateException("当前证书已过期且没有新证书（notAfter ${active.notAfter}）")
                    }
                    return active
            }
        }
    }

    /** 出站用 RemoteTls（便捷） */
    public func outboundTls(now: Int64): RemoteTls {
        outboundMaterial(now).tls
    }

    /**
     * 是否接受某对端主体：
     *   - 被撤销的主体一律拒绝；
     *   - 重叠期内接受旧、新两个主体；
     *   - 重叠期结束只接受当前（新）主体；
     *   - 对应材料已过期时拒绝（到期拒绝）。
     */
    public func acceptsPeer(subject: String, now: Int64): Bool {
        synchronized(mutex) {
            if (revoked.contains(subject)) {
                return false
            }
            match (pending) {
                case Some(next) =>
                    let inWin = now < overlapEnd
                    if (subject == next.subject) {
                        return next.notAfter > now
                    }
                    if (subject == active.subject && inWin) {
                        return active.notAfter > now
                    }
                    false
                case None =>
                    subject == active.subject && active.notAfter > now
            }
        }
    }

    public func decision(now: Int64): RotationDecision {
        synchronized(mutex) {
            let out = match (pending) {
                case Some(next) where now >= overlapEnd => next.subject
                case _ => active.subject
            }
            let accepts = ArrayList<String>()
            match (pending) {
                case Some(next) where now < overlapEnd =>
                    accepts.add(active.subject)
                    accepts.add(next.subject)
                case Some(next) =>
                    accepts.add(next.subject)
                case None =>
                    accepts.add(active.subject)
            }
            RotationDecision(out, accepts.toArray(), pending.isSome() && now < overlapEnd)
        }
    }
}
