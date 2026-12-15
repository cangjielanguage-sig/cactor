/*
 * CActor Agent - 费用账本（计划 20261213 §4.2 第 9 条）
 *
 * 不变量：`已消费 + 已预留 + 可用 == 调整后总额`，且可用 >= 0。
 * 所有方法都返回新实例（不可变），才可在纯事件归约里安全使用。
 *   - reserve：可用不足 → BudgetExceededException（不超卖）；
 *   - settle：超出预留的差额从可用扣，不足时拒绝且保留原预留；
 *   - release：未知预留拒绝（重复释放同样是 UnknownReservationException）；
 *   - adjustTotal：不得低于已占用（已消费 + 已预留），不能把已花费的额度改没。
 * 终态后迟到结算/释放仍可应用（§4.2 第 10 条），账本本身不区分状态。
 */
package cactor_agent

import std.collection.*

/** 一笔费用预留 */
public class CostReservation <: ToString {
    public let reservationId: String
    public let stepId: String
    public let amount: Int64

    public init(reservationId: String, stepId: String, amount: Int64) {
        this.reservationId = reservationId
        this.stepId = stepId
        this.amount = amount
    }

    public func toString(): String {
        "${reservationId}(${stepId})=${amount}"
    }
}

/** 不可变费用账本 */
public class CostAccount <: ToString {
    public let total: Int64
    public let consumed: Int64
    public let reservations: Array<CostReservation>

    public init(total: Int64, consumed: Int64, reservations: Array<CostReservation>) {
        if (total < 0) {
            throw BudgetExceededException("费用总额不能为负: ${total}")
        }
        if (consumed < 0) {
            throw BudgetExceededException("已消费不能为负: ${consumed}")
        }
        if (consumed > total) {
            throw BudgetExceededException("已消费 ${consumed} 超过总额 ${total}")
        }
        let seen = HashSet<String>()
        var reservedSum: Int64 = 0
        for (r in reservations) {
            if (r.amount <= 0) {
                throw BudgetExceededException("预留金额必须为正: ${r.reservationId}=${r.amount}")
            }
            if (seen.contains(r.reservationId)) {
                throw BudgetExceededException("预留编号重复: ${r.reservationId}")
            }
            seen.add(r.reservationId)
            reservedSum += r.amount
        }
        if (consumed + reservedSum > total) {
            throw BudgetExceededException(
                "已消费 + 已预留 (${consumed + reservedSum}) 超过总额 ${total}")
        }
        this.total = total
        this.consumed = consumed
        this.reservations = reservations
    }

    public static func create(total: Int64): CostAccount {
        CostAccount(total, 0, Array<CostReservation>())
    }

    /** 已预留总额 */
    public func reserved(): Int64 {
        var sum: Int64 = 0
        for (r in reservations) {
            sum += r.amount
        }
        sum
    }

    /** 可用额度（恒 >= 0） */
    public func available(): Int64 {
        total - consumed - reserved()
    }

    /** 对账不变量 */
    public func checkInvariant(): Bool {
        available() >= 0 && consumed + reserved() + available() == total
    }

    public func reservation(reservationId: String): Option<CostReservation> {
        for (r in reservations) {
            if (r.reservationId == reservationId) {
                return Some(r)
            }
        }
        None<CostReservation>
    }

    /** 预留；可用不足明确拒绝 */
    public func reserve(reservationId: String, stepId: String, amount: Int64): CostAccount {
        if (reservationId.isEmpty()) {
            throw BudgetExceededException("预留编号不能为空")
        }
        if (reservation(reservationId).isSome()) {
            throw BudgetExceededException("预留编号 ${reservationId} 已存在")
        }
        if (amount <= 0) {
            throw BudgetExceededException("预留金额必须为正: ${amount}")
        }
        if (amount > available()) {
            throw BudgetExceededException(
                "可用额度 ${available()} 不足以预留 ${amount}（总额 ${total}，已消费 ${consumed}，已预留 ${reserved()}）")
        }
        let out = ArrayList<CostReservation>()
        for (r in reservations) {
            out.add(r)
        }
        out.add(CostReservation(reservationId, stepId, amount))
        CostAccount(total, consumed, out.toArray())
    }

    /** 结算：把预留学生消费；超出预留的部分从可用额度扣，不足则拒绝且保留原预留 */
    public func settle(reservationId: String, actual: Int64): CostAccount {
        if (actual < 0) {
            throw BudgetExceededException("结算金额不能为负: ${actual}")
        }
        let target = match (reservation(reservationId)) {
            case Some(r) => r
            case None => throw UnknownReservationException("没有未结算的预留 ${reservationId}")
        }
        if (actual > target.amount) {
            let extra = actual - target.amount
            if (extra > available()) {
                throw BudgetExceededException(
                    "结算 ${actual} 超过预留 ${target.amount}，差额 ${extra} 超过可用额度 ${available()}")
            }
        }
        let out = ArrayList<CostReservation>()
        for (r in reservations) {
            if (r.reservationId != reservationId) {
                out.add(r)
            }
        }
        CostAccount(total, consumed + actual, out.toArray())
    }

    /** 释放预留（取消 / 未执行） */
    public func release(reservationId: String): CostAccount {
        var found = false
        let out = ArrayList<CostReservation>()
        for (r in reservations) {
            if (r.reservationId == reservationId) {
                found = true
            } else {
                out.add(r)
            }
        }
        if (!found) {
            throw UnknownReservationException("没有未结算的预留 ${reservationId}")
        }
        CostAccount(total, consumed, out.toArray())
    }

    /** 调整总额：不得低于已占用 */
    public func adjustTotal(newTotal: Int64): CostAccount {
        if (newTotal < 0) {
            throw BudgetExceededException("费用总额不能为负: ${newTotal}")
        }
        let occupied = consumed + reserved()
        if (newTotal < occupied) {
            throw BudgetExceededException(
                "调整后的总额 ${newTotal} 低于已占用 ${occupied}（已消费 ${consumed} + 已预留 ${reserved()}）")
        }
        CostAccount(newTotal, consumed, reservations)
    }

    public func toString(): String {
        "CostAccount(total=${total} consumed=${consumed} reserved=${reserved()} available=${available()})"
    }
}
