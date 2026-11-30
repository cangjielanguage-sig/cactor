# CActor 官网

基于 [Lou](https://gitcode.com/catorai/lou) Web 框架的 CActor 官方站点，用仓颉编写，静态资源全部内嵌进二进制。视觉与交互对标成熟开源项目官网（Akka / Tokio / Vite 一类）：明暗主题、全局搜索、文档三栏、代码高亮、基准对比与生态/路线图页面。

## 构建与运行

```bash
# 在仓库根目录执行
source tools/env.sh          # 仓颉环境 + CANGJIE_STDX_PATH（Lou 依赖 stdx）
tools/serve_website.sh       # 构建并启动，默认 0.0.0.0:8080
```

或手动：

```bash
source tools/env.sh
cd website
cjpm build -o cactor_website
./target/release/bin/cactor_website
```

环境变量：

| 变量 | 默认值 | 说明 |
|---|---|---|
| `CACTOR_SITE_HOST` | `0.0.0.0` | 监听地址 |
| `CACTOR_SITE_PORT` | `8080` | 监听端口 |

> `cjpm build` 不带 `-o` 时产物名是 `main`；本仓库统一用 `-o cactor_website`（`tools/serve_website.sh` 已代劳）。

## 页面与路由

| 路径 | 说明 |
|---|---|
| `/` | 首页：Hero + 指标 + 能力矩阵 + 基准对比 + 架构 + 用例 + 快速开始 + 在线演示 |
| `/benchmarks` | 基准测试：对比条、数据表、方法学与诚实说明 |
| `/ecosystem` | 模块生态：12 个库模块的职责、层级与状态 |
| `/roadmap` | 路线图：已发布 / 下一步 / 长期 |
| `/docs` | 文档中心（8 篇，按组展示） |
| `/docs/:slug` | 文档详情：三栏布局、面包屑、右侧「本页目录」、上一篇/下一篇；未知 slug 返回带样式的 404 |
| `/api/health` | `{"status":"ok","service":"cactor-website","version":"1.2.1"}` |
| `/api/stats` | 站点版本、模块数与演示统计 |
| `/api/echo` | 串行 Actor 演示，`POST` 表单字段 `text` 或 `GET ?text=` |
| `/css/site.css`、`/js/site.js`、`/favicon.svg`、`/assets/logo.svg` | 内嵌静态资源 |
| `/robots.txt` | 爬虫规则 |

## 交互特性

- **明暗双主题**：跟随系统偏好，可用导航栏按钮切换，`localStorage` 记忆；`<head>` 内联脚本避免首屏闪烁。
- **全局搜索**：`⌘K` / `Ctrl+K` 打开，索引由服务端从文档元数据生成（11 条：8 篇文档 + 3 个主页面），支持键盘上下选择与回车跳转。
- **文档体验**：左侧分组导航（含当前页高亮）、面包屑、右侧本页目录滚动高亮、上一篇/下一篇。
- **代码体验**：无外部依赖的 Cangjie 语法着色、标签页切换、一键复制。
- **在线演示**：`/api/echo` 把请求投递给同一个 `EchoActor`，用 `Mutex` 保护单一状态，复刻邮箱「外部并发、内部串行」；回复中的 `seq` 严格递增。
- **无障碍与 SEO**：跳转正文、`aria` 标签、焦点样式、Open Graph、JSON-LD、`theme-color`。
- **响应式**：960/760 断点折叠网格与导航；390px 宽度无横向溢出。

## 设计说明

- **为什么独立工程**：官网是部署产物，不参与库模块分层检查，也不进 `tools/ci.sh`；它作为根目录下的独立 cjpm 工程存在，只依赖 Lou。
- **为什么内嵌资源**：站点要能在任意工作目录直接运行，不依赖 `public/` 的相对路径；仓库 `.gitignore` 也忽略 `*.html`，内嵌可避免生成被忽略的静态文件。
- **为什么不引入前端构建链**：样式与脚本都是手写、体量可控（CSS ~26 KB、JS ~10 KB），服务端渲染 + 少量原生 JS 已能覆盖搜索、主题、目录与演示，部署只需一个二进制。
- **基准页的诚实口径**：数字来自 2026-11-05 基线文件，页面明确标注「硬件相关、空闲机器重测前保持功能完成、数字待测」。

## 目录

```text
website/
├── cjpm.toml
├── README.md
└── src/
    ├── main.cj    # Lou 应用、中间件、路由
    ├── site.cj    # 页面外壳、导航/页脚、搜索面板、内嵌 CSS/JS/Logo
    ├── pages.cj   # 首页、基准、生态、路线图、文档、404、搜索索引
    └── demo.cj    # 串行 Actor 演示与 JSON API
```

## 验证

```bash
source tools/env.sh
cd website && cjpm build -o cactor_website
CACTOR_SITE_PORT=18099 ./target/release/bin/cactor_website &
for p in / /benchmarks /ecosystem /roadmap /docs /docs/cluster /api/health; do
  curl -s -o /dev/null -w "%{http_code} $p\n" "http://127.0.0.1:18099$p"
done
curl -s -X POST --data-urlencode 'text=你好' http://127.0.0.1:18099/api/echo
```
