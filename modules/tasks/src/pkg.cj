/*
 * CActor Tasks - 计算调度与制品端口（计划 docs/plan/20261213.md §6 W16）
 *
 * 只保留通用契约与本地可验证执行器：
 *   task.cj      TaskSpec 声明/校验、处理器注册表（已注册、可验证版本；禁止远端任意闭包）
 *   resource.cj  ResourcePool：prepare → commit → dispatch 资源组原子预留、释放/对账/抢占/到期
 *   executor.cj  LocalTaskExecutor：有界队列、本地 worker、重复/冲突/过期任务不重复执行
 *   object.cj    ObjectRef / ArtifactStore：范围读取、摘要校验、pin/租约、过期、配额
 * 不放入本模块：Ray 集群管理、GPU 设备隔离、分布式对象存储服务、模型推理池。
 */
package cactor_tasks
