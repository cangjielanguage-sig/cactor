/*
 * CActor - P2-5 Receptionist watch 集合回收
 *
 * 回归点：反复 register→deregister / subscribe→unsubscribe / register→stop 大量 Actor 后，
 * 监视者的 watch 目标数（Receptionist.watchedPathCount）应回落到 0，而不是无界增长。
 */
package cactor_tests.unit.core.typed

import std.unittest.*
import std.unittest.testmacro.*
import std.time.*
import std.collection.*
import cactor_core.typed.*
import cactor_testkit.*

enum SvcMsg {
    | Ping
}

func idleSvc(): TypedBehavior<SvcMsg> {
    TypedBehaviors.receiveMessage<SvcMsg>({ _ => TypedBehaviors.same<SvcMsg>() })
}

func listerSvc(): TypedBehavior<Listing<SvcMsg>> {
    TypedBehaviors.receiveMessage<Listing<SvcMsg>>({ _ => TypedBehaviors.same<Listing<SvcMsg>>() })
}

let WAIT3S = Duration.second * 3

@Test
public class ReceptionistUnwatchTestSuite {
    @TestCase
    public func testDeregisterReleasesWatch(): Unit {
        let kit = ActorTestKit("rec-unwatch-dereg")
        let sys = kit.system.typed()
        let rec = sys.receptionist()
        let key = ServiceKey<SvcMsg>("svc-dereg")
        let refs = Array<TypedActorRef<SvcMsg>>(50, { i => sys.actorOf(idleSvc(), "dereg-${i}") })
        for (r in refs) {
            rec.register(key, r)
        }
        // register 时同步记账，数量立刻可见
        @Expect(rec.watchedPathCount(), 50)
        for (r in refs) {
            rec.deregister(key, r)
        }
        @Expect(rec.watchedPathCount(), 0)
        kit.shutdown()
    }

    @TestCase
    public func testUnsubscribeReleasesWatch(): Unit {
        let kit = ActorTestKit("rec-unwatch-unsub")
        let sys = kit.system.typed()
        let rec = sys.receptionist()
        let key = ServiceKey<SvcMsg>("svc-unsub")
        let subs = Array<TypedActorRef<Listing<SvcMsg>>>(20, { i => sys.actorOf(listerSvc(), "sub-${i}") })
        let handles = ArrayList<ReceptionistSubscription>()
        for (s in subs) {
            handles.add(rec.subscribe(key, s))
        }
        @Expect(rec.watchedPathCount(), 20)
        for (h in handles) {
            rec.unsubscribe(h)
        }
        @Expect(rec.watchedPathCount(), 0)
        kit.shutdown()
    }

    @TestCase
    public func testStoppedActorsReleaseWatch(): Unit {
        let kit = ActorTestKit("rec-unwatch-stop")
        let sys = kit.system.typed()
        let rec = sys.receptionist()
        let key = ServiceKey<SvcMsg>("svc-stop")
        let refs = Array<TypedActorRef<SvcMsg>>(30, { i => sys.actorOf(idleSvc(), "stop-${i}") })
        for (r in refs) {
            rec.register(key, r)
        }
        @Expect(rec.watchedPathCount(), 30)
        for (r in refs) {
            sys.stop(r)
        }
        // 停止由 Terminated → removeAll 异步回收
        @Expect(awaitCondition(WAIT3S, { => rec.watchedPathCount() == 0 }), true)
        @Expect(rec.size(), 0)
        kit.shutdown()
    }
}
