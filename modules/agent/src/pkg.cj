/*
 * CActor Agent - 可恢复执行原语（计划 docs/plan/20261213.md §4）
 *
 * 边界（20261213 §1 / §8）：
 *   - 本模块处理**任意带外部副作用的运行**（订单支付、审批流、长任务）：事件归约、预算预留与结算、
 *     审批绑定、取消传播、补偿、副作用幂等键与崩溃恢复对账；
 *   - **不包含**：LLM/模型客户端、提示词、Agent loop、工具 schema 注册、长期/情节记忆与向量索引、
 *     模型路由与推理调度、Agent 计划 DSL。这些属于 `pic` 或外部适配器；
 *   - 依赖只到 `cactor_foundation + cactor_core + cactor_persistence`，单机可用，无需集群或网络。
 *
 * 落点：
 *   errors.cj  异常类型
 *   clock.cj   RunClock（时间注入，测试可用虚拟时钟）
 *   cost.cj    CostAccount 不可变预算账本
 *   model.cj   RunEvent / RunState / RunSnapshot / RunReducer（纯归约）
 *   codec.cj   RunEvent 的持久化文本编码（严格解码）
 *   store.cj   RunStore（CommitStore 之上的持久化）与 RunRecoverer
 *   ports.cj   ToolPort 契约与文件/内存参考实现
 *   engine.cj  RunEngine（先提交后动作）与 RunActor 行为
 */
package cactor_agent
