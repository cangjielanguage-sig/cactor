/*
 * CActor - ActorPath 哈希与相等性（P2-1）
 *
 * 此前 ActorPath.hashCode() 只取 system 段，同一系统下所有路径哈希相同，
 * 放进 HashMap/HashSet 后退化为链表。本用例锁定"不同 path 哈希不同、相等性与哈希一致"。
 */
package cactor_tests.unit.core.edge_cases

import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.{ActorPath}

@Test
public class ActorPathHashTest {
    @TestCase
    public func differentPathsUnderSameSystemHaveDifferentHashes(): Unit {
        let a = ActorPath("sys", "/user/a")
        let b = ActorPath("sys", "/user/b")
        // 内容不同 → 哈希不同（不要求绝对无碰撞，但这两个常见路径必须区分开）
        @Expect(a.hashCode() != b.hashCode(), true)
    }

    @TestCase
    public func equalPathsShareHashAndBehaveInHashMap(): Unit {
        let a = ActorPath("sys", "/user/a")
        let a2 = ActorPath("sys", "/user/a")
        let b = ActorPath("sys", "/user/b")
        @Expect(a.equals(a2), true)
        @Expect(a.hashCode(), a2.hashCode())

        let map = HashMap<ActorPath, Int64>()
        map[a] = 1
        map[b] = 2
        @Expect(map.size, 2)
        // 用内容相等的另一个实例取回，证明 HashMap 按 path 区分而不是被 system 段压成一格
        @Expect(map[ActorPath("sys", "/user/a")], 1)
        @Expect(map[ActorPath("sys", "/user/b")], 2)
    }
}
