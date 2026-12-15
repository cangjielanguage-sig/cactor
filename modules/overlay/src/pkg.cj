/*
 * CActor Overlay - P2P 覆盖层包
 *
 * 计划 §4.1：本模块只负责"邻居、候选发现、NAT、中继、DHT"，对外契约是
 * `PeerDiscovery` 与 `PathResolver`，**禁止**依赖强一致所有权与 Agent 模型。
 *
 * 依赖方向：只依赖 foundation 与 remote（同层 2），不反向依赖 cluster。
 */
package cactor_overlay
