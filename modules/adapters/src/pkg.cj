/*
 * CActor Adapters - 可选适配器与端口（计划 docs/plan/20261213.md §5 W15）
 *
 * 定位：只交付端口契约与隔离适配器，不把 Agent 业务语义引入核心库：
 *   - ModelPort（model_port.cj）：complete/stream/cancel 异步契约，只记录摘要；
 *     MemoryModelAdapter / FileModelAdapter 为参考实现，不含模型客户端/路由/提示词/推理引擎；
 *   - MCP client（mcp_client.cj）：JSON-RPC 适配与调用映射；远端工具描述不能自行授权，
 *     调用必须显式通过 ToolAuthorizer；上游令牌不转发；本地 stub 用 cactor_platform.mcp.McpServer；
 *   - A2A 薄映射（a2a.cj）：Card/Task/Message/Artifact/stream/cancel 的状态与运行映射端口，
 *     不含完整 A2A 协议栈或 Agent Card 编排；
 *   - 租户流作用域（stream_scope.cj）：在 DurableStream 上加租户命名空间隔离与游标续读契约。
 * 租户长期/情节记忆与向量索引不在 CActor（见 docs/agent-integration.md）。
 */
package cactor_adapters
