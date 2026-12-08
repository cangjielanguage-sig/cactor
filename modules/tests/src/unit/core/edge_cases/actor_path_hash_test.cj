/*
 * CActor - ActorPath 哈希与相等性（P2-1）
 *
 * 此前 ActorPath.hashCode() 只取 system 段，同一系统下所有路径哈希相同，
 * 放进 HashMap/HashSet 后退化为链表。本用例锁定"不同 path 哈希不同、相等性与哈希一致"。
 */
package cactor_tests.unit.core.edge_cases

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
    public func equalPathsShareHash(): Unit {
        let a = ActorPath("sys", "/user/a")
        let a2 = ActorPath("sys", "/user/a")
        @Expect(a.equals(a2), true)
        // 相等对象哈希必须一致（HashMap 正确性的前提）
        @Expect(a.hashCode(), a2.hashCode())
        // 仅 system 相同、path 不同不得被判等
        @Expect(a.equals(ActorPath("sys", "/user/b")), false)
    }
}
