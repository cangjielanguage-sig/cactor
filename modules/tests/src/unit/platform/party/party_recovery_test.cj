/*
 * CActor Platform.Party - 睡眠/重启后的成员关系恢复（P1-12）
 *
 * 覆盖：
 *   1. 快照只保存成员路径（可序列化），JSON 往返不丢 id/role/路径；
 *   2. 恢复时按路径解析回引用：全部可解析则成员完整；解析失败的成员进入 disconnectedMembers()
 *      并通知其余成员（不静默丢弃）；
 *   3. 主持人/公开性等元信息随快照恢复。
 */
package cactor_tests.unit.platform.party

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.{Actor, ActorContext, ActorRef}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_platform.party.*
import cactor_testkit.*

class RecoveryProbeActor <: Actor {
    let seen = EventRecorder()

    public prop name: String {
        get() { "party-recovery-probe" }
    }

    public prop description: String {
        get() { "party recovery probe" }
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case s: StringMessage => seen.record(s.getContent())
            case _ => return MessageResult.Unhandled
        }
        MessageResult.Handled
    }
}

/** 测试用解析器：按路径查表；表里没有 → 解析失败（模拟睡眠后丢失的成员） */
class MappingPartyResolver <: PartyMemberResolver {
    private let refs: HashMap<String, ActorRef>

    init(refs: HashMap<String, ActorRef>) {
        this.refs = refs
    }

    public func resolve(path: String): Option<ActorRef> {
        refs.get(path)
    }
}

@Test
public class PartyRecoveryTest {
    @TestCase
    public func snapshotRoundTripsThroughJson(): Unit {
        let kit = ActorTestKit("party-snapshot")
        let party = PartyHost.start(kit.system, "party-snapshot")
        let r1 = kit.actorOf({ => RecoveryProbeActor() }, "snap-a")
        let r2 = kit.actorOf({ => RecoveryProbeActor() }, "snap-b")
        @Expect(party.join(PartyMember.create("a", "host", r1)).accepted, true)
        @Expect(party.join(PartyMember.create("b", "member", r2)).accepted, true)

        let snapshot = party.snapshot()
        @Expect(snapshot.members.size, 2)
        @Expect(snapshot.hostId, "a")
        // 成员只存路径字符串，不含引用
        @Expect(snapshot.members[0].path, r1.path.toString())

        let restored = PartySnapshot.fromJson(snapshot.toJson()).getOrThrow()
        @Expect(restored.members.size, 2)
        @Expect(restored.members[0].id, "a")
        @Expect(restored.members[1].role, "member")
        @Expect(restored.hostId, "a")
        @Expect(restored.members[0].path, r1.path.toString())

        party.stop()
        kit.shutdown()
    }

    @TestCase
    public func resumeResolvesMembersAndMarksLostOnesDisconnected(): Unit {
        let kit = ActorTestKit("party-resume")
        let party = PartyHost.start(kit.system, "party-resume")
        let pA = RecoveryProbeActor()
        let pB = RecoveryProbeActor()
        let pC = RecoveryProbeActor()
        let rA = kit.actorOf({ => pA }, "res-a")
        let rB = kit.actorOf({ => pB }, "res-b")
        let rC = kit.actorOf({ => pC }, "res-c")
        @Expect(party.join(PartyMember.create("a", "host", rA)).accepted, true)
        @Expect(party.join(PartyMember.create("b", "member", rB)).accepted, true)
        @Expect(party.join(PartyMember.create("c", "member", rC)).accepted, true)

        let snapshot = party.snapshot()
        // 模拟睡眠：旧 Party 停止，成员 Actor 仍在（会被解析器找回）
        party.stop()

        // a、b 可解析；c 的路径故意不放进来（模拟睡眠后丢失）
        let refs = HashMap<String, ActorRef>()
        refs[rA.path.toString()] = rA
        refs[rB.path.toString()] = rB
        let resumed = PartyHost.resume(kit.system, "party-resumed", snapshot, MappingPartyResolver(refs))

        let ids = resumed.memberIds()
        @Expect(ids.size, 2)
        @Expect(ids[0], "a")
        @Expect(ids[1], "b")
        @Expect(resumed.hostId(), "a")

        // 丢失的成员可观测：id/role/路径/原因都在
        let lost = resumed.disconnectedMembers()
        @Expect(lost.size, 1)
        @Expect(lost[0].id, "c")
        @Expect(lost[0].path, rC.path.toString())
        @Expect(lost[0].reason.isEmpty(), false)

        // 其余成员收到"某人断开"的通知（不是静默丢人）
        @Expect(awaitCondition(Duration.second * 5, { => pA.seen.count("party.member.disconnected:c") == 1 }), true)
        @Expect(awaitCondition(Duration.second * 5, { => pB.seen.count("party.member.disconnected:c") == 1 }), true)

        resumed.stop()
        kit.shutdown()
    }
}
