/*
 * CActor Platform.Protocol - F5 平台门面
 *
 * `ProtocolCapabilities` 从 `PeerWireProfile` 读出对端能力，调用方不必自己拼能力位；
 * 旧对端（未宣告能力）必须按保守值处理（所有可选能力 false、maxFrameBytes 未知）。
 */
package cactor_tests.unit.platform.protocol

import std.unittest.*
import std.unittest.testmacro.*
import cactor_platform.protocol.*

@Test
public class ProtocolCapabilitiesTest {
    @TestCase
    public func negotiatedProfileExposesCapabilities(): Unit {
        let profile = PeerWireProfile("127.0.0.1:9000", 7, WireProtocol.CURRENT_VERSION,
            WireProtocol.LOCAL_CAPABILITIES, true, maxFrameBytes: 65536)
        let caps = ProtocolCapabilities(profile)
        @Expect(caps.negotiated, true)
        @Expect(caps.protocolVersion, WireProtocol.CURRENT_VERSION)
        @Expect(caps.rawCapabilities, WireProtocol.LOCAL_CAPABILITIES)
        @Expect(caps.shortTypeIds, true)
        @Expect(caps.compression, true)
        @Expect(caps.chunking, true)
        @Expect(caps.goAwayWithReason, true)
        @Expect(caps.backpressureMetadata, true)
        @Expect(caps.maxFrameBytes, 65536)
        @Expect(caps.summary().contains("maxFrame=65536"), true)
    }

    @TestCase
    public func legacyProfileIsConservative(): Unit {
        let profile = PeerWireProfile("127.0.0.1:9001", 8, WireProtocol.LEGACY_VERSION,
            WireProtocol.CAP_NONE, false)
        let caps = ProtocolCapabilities(profile)
        @Expect(caps.negotiated, false)
        @Expect(caps.shortTypeIds, false)
        @Expect(caps.compression, false)
        @Expect(caps.chunking, false)
        @Expect(caps.goAwayWithReason, false)
        @Expect(caps.backpressureMetadata, false)
        @Expect(caps.maxFrameBytes, 0)
        @Expect(caps.summary().startsWith("legacy "), true)
        // 门面同时重导出了能力位与 GoAway 原因，平台使用方不需要再依赖 remote
        @Expect(WireProtocol.supports(WireProtocol.CAP_GOAWAY, WireProtocol.CAP_GOAWAY), true)
        @Expect(GoAwayReason.FrameTooLarge.toString(), "FrameTooLarge")
        // 第三支柱（背压容量）也由本门面暴露，调用方不必直接依赖 patterns
        let result = OfferResult.Backpressured(3, 8)
        match (result) {
            case Backpressured(inFlight, limit) =>
                @Expect(inFlight, 3)
                @Expect(limit, 8)
            case _ => @Fail("背压结果应携带在途数与上限")
        }
        @Expect(result.isBackpressured(), true)
    }

    /** 更高版本的对端可能带来本版本不认识的位：必须保留在 rawCapabilities 与摘要里，不被静默丢弃 */
    @TestCase
    public func unknownCapabilityBitIsPreserved(): Unit {
        let unknown: UInt64 = UInt64(1) << UInt64(10)
        let profile = PeerWireProfile("127.0.0.1:9002", 9, 3, WireProtocol.CAP_GOAWAY | unknown, true)
        let caps = ProtocolCapabilities(profile)
        @Expect(caps.rawCapabilities, WireProtocol.CAP_GOAWAY | unknown)
        @Expect(caps.goAwayWithReason, true)
        @Expect(caps.shortTypeIds, false)
        @Expect(caps.maxFrameBytes, 0)
        @Expect(caps.summary().contains("bit10"), true)
    }
}
