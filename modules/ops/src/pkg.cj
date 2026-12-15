/*
 * CActor Ops - 运营原语（计划 docs/plan/20261213.md §7 W17）
 *
 *   telemetry.cj  有界基数指标（固定维度 + 租户号分桶）+ 脱敏 Trace 采样与按 traceId 查询
 *   health.cj     独立组件健康检查（控制面/目录/证书到期/对象存储/存储）
 *   autoscale.cj  自动伸缩/背压反馈信号（排队年龄、时延、内存、下游信用、GPU 队列）
 *   release.cj    发布包清单（版本/提交/产物摘要，确定性输出）
 * 不包含：指标服务端、外部 tracing 导出、真实云自动伸缩 API 调用、发布上传。
 */
package cactor_ops
