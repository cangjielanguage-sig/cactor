/*
 * CActor Website - 站点骨架
 *
 * 页面外壳、顶部导航（搜索 / 主题切换）、页脚，以及内嵌 CSS / JS / Logo。
 *
 * 设计对标成熟开源项目官网：
 * - 明暗双主题，跟随系统并有手动切换（localStorage 记忆，head 内联脚本防闪烁）
 * - 全局搜索（Cmd/Ctrl+K），索引由服务端从 DOC_LIST 生成
 * - 文档三栏：左侧分组导航、正文、右侧「本页目录」滚动高亮
 * - 代码块前端着色、标签页、一键复制，无外部前端依赖
 *
 * 为什么把资源内嵌进二进制：官网要能在任意目录直接运行，不依赖 public/ 相对路径；
 * 仓库 .gitignore 也忽略 *.html，内嵌避免生成被忽略的静态文件。
 */
package cactor_website

/// 站点版本（与 12 个库模块保持一致）
let SITE_VERSION = "1.2.1"

/// 仓颉 Actor 运行时的一句话定位
let SITE_TAGLINE = "仓颉 Actor 模型库 · AI Agent 的底层运行时"

/// 站点 Logo（同时用于导航、页脚与 favicon 路由）
let LOGO_SVG = """
<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64" width="100%" height="100%" role="img" aria-hidden="true">
  <defs>
    <linearGradient id="cg" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0" stop-color="#4f8cff"/>
      <stop offset="1" stop-color="#8b5cf6"/>
    </linearGradient>
  </defs>
  <circle cx="32" cy="32" r="26" fill="none" stroke="url(#cg)" stroke-width="4"/>
  <circle cx="32" cy="14" r="5" fill="#4f8cff"/>
  <circle cx="14" cy="42" r="5" fill="#8b5cf6"/>
  <circle cx="50" cy="42" r="5" fill="#22d3ee"/>
  <path d="M32 19 L18 40 M32 19 L46 40 M18 42 L46 42" stroke="url(#cg)" stroke-width="2.5" fill="none" stroke-linecap="round"/>
</svg>
"""

/// HTML 转义：文档与示例代码里会出现 < > & 等字符
func escHtml(s: String): String {
    s.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace("\"", "&quot;")
}

/// 示例代码里用 `$@{` 代替 `${`，避免 Cangjie 多行字符串把它当插值。
func restoreDollar(code: String): String {
    let marker = "$" + "@{"
    let target = "$" + "{"
    code.replace(marker, target)
}

/// 渲染一个带标题栏与复制按钮的代码块。code 为原始代码，内部统一转义。
func codeBlock(code: String): String {
    return """
<div class="code">
  <div class="code-bar">
    <span class="code-dots"><i></i><i></i><i></i></span>
    <span class="code-lang">cangjie</span>
    <button class="code-copy" type="button">复制</button>
  </div>
  <pre><code>${escHtml(restoreDollar(code))}</code></pre>
</div>
"""
}

/// 导航项高亮
func navClass(active: String, key: String): String {
    if (active == key) {
        return "nav-link is-active"
    }
    return "nav-link"
}

/// 顶部导航
func navBar(active: String): String {
    return """
<header class="topbar">
  <div class="wrap topbar-inner">
    <a class="brand" href="/" aria-label="CActor 首页">
      <span class="brand-logo">${LOGO_SVG}</span>
      <span class="brand-text">CActor</span>
    </a>
    <nav class="nav" id="site-nav" aria-label="主导航">
      <a class="${navClass(active, "home")}" href="/">首页</a>
      <a class="${navClass(active, "docs")}" href="/docs">文档</a>
      <a class="${navClass(active, "benchmarks")}" href="/benchmarks">基准</a>
      <a class="${navClass(active, "ecosystem")}" href="/ecosystem">生态</a>
      <a class="${navClass(active, "roadmap")}" href="/roadmap">路线图</a>
      <a class="${navClass(active, "demo")}" href="/#demo">演示</a>
    </nav>
    <div class="nav-actions">
      <button class="search-trigger" type="button" aria-label="搜索">
        <span class="search-label">搜索</span>
        <kbd>⌘K</kbd>
      </button>
      <button class="theme-toggle" id="theme-toggle" type="button" aria-label="切换主题">
        <span class="theme-dot"></span>
      </button>
      <a class="nav-cta" href="/docs/getting-started">开始使用</a>
      <button class="nav-toggle" type="button" aria-label="切换导航" aria-expanded="false">菜单</button>
    </div>
  </div>
</header>
"""
}

/// 页脚
func footerBar(): String {
    return """
<footer class="footer">
  <div class="wrap footer-inner">
    <div class="footer-brand">
      <span class="brand-logo small">${LOGO_SVG}</span>
      <div>
        <div class="footer-title">CActor</div>
        <div class="footer-desc">${SITE_TAGLINE}</div>
        <div class="footer-note">v${SITE_VERSION} · MIT License</div>
      </div>
    </div>
    <div class="footer-cols">
      <div class="footer-col">
        <div class="footer-head">产品</div>
        <a href="/">首页</a>
        <a href="/benchmarks">基准测试</a>
        <a href="/ecosystem">模块生态</a>
        <a href="/roadmap">路线图</a>
      </div>
      <div class="footer-col">
        <div class="footer-head">文档</div>
        <a href="/docs/getting-started">快速开始</a>
        <a href="/docs/typed-actors">类型化 Actor</a>
        <a href="/docs/supervision">监督与容错</a>
        <a href="/docs/architecture">模块与分层</a>
      </div>
      <div class="footer-col">
        <div class="footer-head">社区</div>
        <a href="https://cangjie-lang.cn/" target="_blank" rel="noopener">仓颉官网</a>
        <a href="https://pkg.cangjie-lang.cn/" target="_blank" rel="noopener">中心仓</a>
        <a href="https://atomgit.com/Cangjie-SIG/cactor" target="_blank" rel="noopener">源码仓库</a>
      </div>
    </div>
  </div>
  <div class="wrap footer-bottom">
    <span>© 2026 CActor · 用仓颉与 Lou 构建</span>
    <span>文档内容以仓库 docs/ 为准</span>
  </div>
</footer>
"""
}

/// 全局搜索面板（默认隐藏）
func searchOverlay(): String {
    return """
<div class="search-overlay" id="search-overlay" hidden>
  <div class="search-panel" role="dialog" aria-modal="true" aria-label="搜索文档">
    <input id="search-input" type="text" placeholder="搜索文档、页面…" autocomplete="off" spellcheck="false"/>
    <div class="search-results" id="search-results"></div>
    <div class="search-hint"><span>↑ ↓ 选择</span><span>Enter 打开</span><span>Esc 关闭</span></div>
  </div>
</div>
"""
}

/// 页面外壳
func layout(title: String, active: String, body: String): String {
    return """
<!DOCTYPE html>
<html lang="zh-CN" data-theme="dark">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1"/>
  <title>${title} · CActor</title>
  <meta name="description" content="CActor —— 仓颉语言 Actor 模型库，AI Agent 的底层运行时：私有上下文、串行邮箱、监督树、位置透明。"/>
  <meta name="theme-color" content="#070b16"/>
  <meta property="og:title" content="${title} · CActor"/>
  <meta property="og:description" content="仓颉 Actor 模型库，AI Agent 的底层运行时。"/>
  <meta property="og:type" content="website"/>
  <meta name="twitter:card" content="summary"/>
  <link rel="icon" type="image/svg+xml" href="/favicon.svg"/>
  <link rel="stylesheet" href="/css/site.css"/>
  <script>
  (function () {
    try {
      var t = localStorage.getItem('cactor-theme');
      if (!t) {
        t = window.matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark';
      }
      document.documentElement.setAttribute('data-theme', t);
    } catch (e) {
      document.documentElement.setAttribute('data-theme', 'dark');
    }
  })();
  </script>
  <script type="application/ld+json">{"@context":"https://schema.org","@type":"SoftwareApplication","name":"CActor","applicationCategory":"DeveloperApplication","operatingSystem":"Linux, macOS","offers":{"@type":"Offer","price":"0","priceCurrency":"USD"}}</script>
</head>
<body>
<a class="skip" href="#main">跳到正文</a>
${navBar(active)}
<main id="main">
${body}
</main>
${footerBar()}
${searchOverlay()}
<script>window.__CActorDocs__ = ${searchIndexJson()};</script>
<script src="/js/site.js" defer></script>
</body>
</html>
"""
}

/// 内嵌样式表：明暗双主题、响应式、无外部依赖。
let SITE_CSS = """
:root {
  color-scheme: dark;
  --bg: #070b16;
  --bg-soft: #0a1020;
  --surface: #0e1424;
  --surface-2: #131b30;
  --line: #1e2a44;
  --line-strong: #2c3d63;
  --text: #e7eefc;
  --muted: #94a3bf;
  --heading: #f4f8ff;
  --brand: #4f8cff;
  --brand-2: #8b5cf6;
  --cyan: #22d3ee;
  --ok: #22c55e;
  --warn: #f59e0b;
  --danger: #ef4444;
  --radius: 16px;
  --shadow: 0 24px 60px -30px rgba(79, 140, 255, 0.45);
  --topbar: rgba(7, 11, 22, 0.72);
  --code-bg: #08101f;
  --hero-glow: rgba(79, 140, 255, 0.16);
}

html[data-theme="light"] {
  color-scheme: light;
  --bg: #f6f8fd;
  --bg-soft: #ffffff;
  --surface: #ffffff;
  --surface-2: #eef3fc;
  --line: #dbe4f3;
  --line-strong: #c3d2ea;
  --text: #1b2436;
  --muted: #5c6b85;
  --heading: #0f1728;
  --brand: #2563eb;
  --brand-2: #7c3aed;
  --cyan: #0891b2;
  --ok: #16a34a;
  --shadow: 0 20px 50px -30px rgba(37, 99, 235, 0.35);
  --topbar: rgba(255, 255, 255, 0.78);
  --hero-glow: rgba(37, 99, 235, 0.08);
}

* { box-sizing: border-box; }

html { scroll-behavior: smooth; scroll-padding-top: 80px; }

body {
  margin: 0;
  background:
    radial-gradient(1200px 600px at 80% -10%, rgba(139, 92, 246, 0.16), transparent 60%),
    radial-gradient(1000px 520px at 10% -20%, var(--hero-glow), transparent 55%),
    var(--bg);
  color: var(--text);
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
  line-height: 1.65;
  -webkit-font-smoothing: antialiased;
  transition: background-color .2s ease, color .2s ease;
}

html[data-theme="light"] body {
  background:
    radial-gradient(1000px 520px at 90% -10%, rgba(124, 58, 237, 0.08), transparent 60%),
    radial-gradient(900px 480px at 5% -20%, var(--hero-glow), transparent 55%),
    var(--bg);
}

a { color: inherit; text-decoration: none; }

.wrap { width: min(1160px, 92vw); margin: 0 auto; }

.skip {
  position: absolute;
  left: -999px;
  top: 8px;
  z-index: 200;
  padding: 8px 14px;
  border-radius: 10px;
  background: var(--brand);
  color: #fff;
}
.skip:focus { left: 12px; }

/* ---------- 顶部导航 ---------- */
.topbar {
  position: sticky;
  top: 0;
  z-index: 50;
  backdrop-filter: blur(14px);
  background: var(--topbar);
  border-bottom: 1px solid var(--line);
}
.topbar-inner { display: flex; align-items: center; gap: 20px; height: 64px; }
.brand { display: flex; align-items: center; gap: 10px; font-weight: 700; letter-spacing: 0.02em; }
.brand-logo { width: 30px; height: 30px; display: inline-flex; }
.brand-logo.small { width: 34px; height: 34px; }
.brand-text { font-size: 18px; }
.nav { display: flex; align-items: center; gap: 4px; margin-left: 8px; }
.nav-link {
  padding: 8px 12px;
  border-radius: 10px;
  color: var(--muted);
  font-size: 14px;
  transition: color .16s ease, background .16s ease;
}
.nav-link:hover { color: var(--text); background: rgba(127, 150, 200, 0.1); }
.nav-link.is-active { color: var(--heading); background: rgba(79, 140, 255, 0.14); }
.nav-actions { display: flex; align-items: center; gap: 8px; margin-left: auto; }
.nav-cta {
  padding: 9px 16px;
  border-radius: 10px;
  font-size: 14px;
  font-weight: 600;
  color: #fff;
  background: linear-gradient(135deg, var(--brand), var(--brand-2));
  box-shadow: 0 10px 24px -12px rgba(79, 140, 255, 0.9);
}
.nav-toggle {
  display: none;
  padding: 8px 12px;
  border-radius: 10px;
  border: 1px solid var(--line);
  background: var(--surface);
  color: var(--text);
  font-size: 14px;
  cursor: pointer;
}
.search-trigger {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  padding: 7px 10px;
  border-radius: 10px;
  border: 1px solid var(--line);
  background: var(--surface);
  color: var(--muted);
  font-size: 13px;
  cursor: pointer;
}
.search-trigger:hover { color: var(--text); border-color: var(--line-strong); }
.search-trigger kbd, .search-hint kbd {
  padding: 2px 6px;
  border-radius: 6px;
  border: 1px solid var(--line);
  background: var(--surface-2);
  color: var(--muted);
  font-family: inherit;
  font-size: 11px;
}
.search-trigger.small { width: 100%; justify-content: space-between; }
.theme-toggle {
  width: 36px; height: 36px;
  display: inline-flex; align-items: center; justify-content: center;
  border-radius: 10px;
  border: 1px solid var(--line);
  background: var(--surface);
  cursor: pointer;
}
.theme-dot {
  width: 16px; height: 16px;
  border-radius: 50%;
  background: linear-gradient(135deg, #fbbf24, #f97316);
  box-shadow: 0 0 0 3px rgba(251, 191, 36, 0.15);
}
html[data-theme="light"] .theme-dot {
  background: linear-gradient(135deg, #0f1728, #475569);
  box-shadow: 0 0 0 3px rgba(15, 23, 40, 0.12);
}

/* ---------- Hero ---------- */
.hero { padding: 84px 0 40px; }
.hero-grid { display: grid; grid-template-columns: 1.02fr 1fr; gap: 48px; align-items: center; }
.hero-grid > *, .demo-grid > *, .arch-grid > *, .docs-layout > *, .grid-3 > *, .grid-4 > * { min-width: 0; }
.hero-visual, .tabs, .tab-panel, .code { min-width: 0; max-width: 100%; }
.eyebrow {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  padding: 6px 12px;
  border-radius: 999px;
  border: 1px solid var(--line);
  background: rgba(79, 140, 255, 0.08);
  color: var(--muted);
  font-size: 13px;
}
.eyebrow i { width: 6px; height: 6px; border-radius: 50%; background: var(--ok); box-shadow: 0 0 10px var(--ok); }
.hero h1 {
  margin: 20px 0 6px;
  font-size: clamp(36px, 5vw, 60px);
  line-height: 1.06;
  letter-spacing: -0.025em;
  color: var(--heading);
}
.grad {
  background: linear-gradient(120deg, #8ab4ff, #a78bfa 45%, #22d3ee);
  -webkit-background-clip: text;
  background-clip: text;
  color: transparent;
}
.hero-sub { font-size: clamp(20px, 2.4vw, 28px); margin: 0 0 16px; color: var(--heading); font-weight: 600; }
.hero p.lead { color: var(--muted); font-size: 17px; max-width: 36em; margin: 0 0 24px; }
.hero-actions { display: flex; flex-wrap: wrap; gap: 12px; margin: 22px 0 20px; }
.btn {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 8px;
  padding: 12px 20px;
  border-radius: 12px;
  font-weight: 600;
  font-size: 15px;
  border: 1px solid transparent;
  cursor: pointer;
  transition: transform .12s ease, border-color .16s ease, background .16s ease;
}
.btn:active { transform: translateY(1px); }
.btn-primary { color: #fff; background: linear-gradient(135deg, var(--brand), var(--brand-2)); box-shadow: var(--shadow); }
.btn-ghost { color: var(--text); border-color: var(--line); background: var(--surface); }
.btn-ghost:hover { border-color: var(--line-strong); }

.install {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 8px 10px 8px 16px;
  border-radius: 12px;
  border: 1px solid var(--line);
  background: var(--surface);
  width: fit-content;
  max-width: 100%;
}
.install-label { color: var(--muted); font-size: 12px; letter-spacing: 0.08em; }
.install code { font-family: "SF Mono", Menlo, Consolas, monospace; font-size: 13px; color: var(--text); }
.copy-btn {
  margin-left: 6px;
  padding: 5px 10px;
  border-radius: 8px;
  border: 1px solid var(--line);
  background: var(--surface-2);
  color: var(--muted);
  font-size: 12px;
  cursor: pointer;
}
.copy-btn:hover { color: var(--text); border-color: var(--line-strong); }

.chips { display: flex; flex-wrap: wrap; gap: 8px; }
.chips span {
  padding: 4px 10px;
  border-radius: 999px;
  border: 1px solid var(--line);
  color: var(--muted);
  font-size: 12px;
  background: var(--surface);
}

/* ---------- 标签页与代码 ---------- */
.tabs { border-radius: var(--radius); }
.tab-bar { display: flex; gap: 6px; margin-bottom: 10px; }
.tab {
  padding: 7px 12px;
  border-radius: 9px;
  border: 1px solid transparent;
  background: transparent;
  color: var(--muted);
  font-size: 13px;
  cursor: pointer;
}
.tab:hover { color: var(--text); }
.tab.is-active { color: var(--heading); border-color: var(--line); background: var(--surface); }
.tab-panel { display: none; }
.tab-panel.is-active { display: block; }

.code {
  border: 1px solid var(--line);
  border-radius: 14px;
  overflow: hidden;
  background: var(--code-bg);
  box-shadow: var(--shadow);
}
.code-bar { display: flex; align-items: center; gap: 10px; padding: 10px 14px; background: #0c1526; border-bottom: 1px solid #1e2a44; }
.code-dots { display: inline-flex; gap: 6px; }
.code-dots i { width: 10px; height: 10px; border-radius: 50%; display: inline-block; }
.code-dots i:nth-child(1) { background: #ff5f57; }
.code-dots i:nth-child(2) { background: #febc2e; }
.code-dots i:nth-child(3) { background: #28c840; }
.code-lang { color: #94a3bf; font-size: 12px; }
.code-copy {
  margin-left: auto;
  padding: 4px 10px;
  border-radius: 8px;
  border: 1px solid #1e2a44;
  background: transparent;
  color: #94a3bf;
  font-size: 12px;
  cursor: pointer;
}
.code-copy:hover { color: #e7eefc; border-color: #2c3d63; }
.code pre { margin: 0; padding: 18px; overflow: auto; max-height: 460px; max-width: 100%; }
.code code {
  font-family: "SF Mono", "JetBrains Mono", Menlo, Consolas, monospace;
  font-size: 13px;
  line-height: 1.72;
  color: #cfe0ff;
  white-space: pre;
  display: block;
}
.tok-kw { color: #c792ea; }
.tok-str { color: #a5e075; }
.tok-com { color: #6b7a99; font-style: italic; }
.tok-num { color: #f2b46d; }
.tok-type { color: #7dd3fc; }
.tok-id { color: #cfe0ff; }

/* ---------- 指标 ---------- */
.section { padding: 66px 0; }
.section.tight { padding: 30px 0; }
.section-head { max-width: 760px; margin-bottom: 32px; }
.kicker { display: inline-block; color: var(--brand); font-size: 12px; font-weight: 700; letter-spacing: 0.14em; margin-bottom: 10px; }
.section-head h2 { font-size: clamp(26px, 3.4vw, 40px); margin: 0 0 12px; letter-spacing: -0.02em; color: var(--heading); }
.section-head p { color: var(--muted); margin: 0; font-size: 17px; }
.stats { display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; }
.stat {
  padding: 18px;
  border-radius: 14px;
  border: 1px solid var(--line);
  background: linear-gradient(180deg, var(--surface), var(--bg-soft));
}
.stat b { display: block; font-size: 26px; letter-spacing: -0.02em; color: var(--heading); }
.stat span { color: var(--muted); font-size: 13px; display: block; }
.stat em { color: var(--muted); font-size: 12px; font-style: normal; opacity: 0.85; display: block; margin-top: 6px; }

/* ---------- 卡片 ---------- */
.grid-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 18px; }
.grid-4 { display: grid; grid-template-columns: repeat(4, 1fr); gap: 16px; }
.card {
  padding: 22px;
  border-radius: var(--radius);
  border: 1px solid var(--line);
  background: linear-gradient(180deg, var(--surface), var(--bg-soft));
  transition: transform .18s ease, border-color .18s ease;
}
.card:hover { transform: translateY(-3px); border-color: var(--line-strong); }
.card .ico {
  width: 38px; height: 38px; border-radius: 11px;
  display: inline-flex; align-items: center; justify-content: center;
  background: rgba(79, 140, 255, 0.14);
  color: var(--brand);
  font-size: 18px;
  margin-bottom: 14px;
}
.card h3 { margin: 0 0 8px; font-size: 17px; color: var(--heading); }
.card p { margin: 0; color: var(--muted); font-size: 14px; }
.card-more { display: inline-block; margin-top: 14px; color: var(--brand); font-size: 13px; font-weight: 600; }

/* ---------- 基准 ---------- */
.bench { border: 1px solid var(--line); border-radius: var(--radius); background: var(--surface); padding: 18px; overflow: hidden; }
.bench-head, .bench-row { display: grid; grid-template-columns: 130px 1fr 1fr 1fr; gap: 14px; align-items: center; }
.bench-head { color: var(--muted); font-size: 12px; padding: 0 4px 12px; border-bottom: 1px solid var(--line); }
.bench-row { padding: 11px 4px; border-bottom: 1px dashed var(--line); }
.bench-row:last-of-type { border-bottom: 0; }
.bench-name { font-size: 13px; color: var(--text); }
.bench-track { background: var(--surface-2); border-radius: 999px; height: 26px; overflow: hidden; }
.bench-bar {
  height: 100%;
  display: flex;
  align-items: center;
  justify-content: flex-end;
  padding-right: 8px;
  border-radius: 999px;
  background: linear-gradient(90deg, rgba(79, 140, 255, 0.35), rgba(79, 140, 255, 0.75));
  min-width: 0;
}
.bench-bar span { font-size: 11px; color: #eaf1ff; white-space: nowrap; }
.bench-bar.is-us { background: linear-gradient(90deg, var(--brand), var(--brand-2)); }
.bench-bar[style*="width:0%"] { display: none; }
.bench-legend { display: flex; gap: 18px; padding: 14px 4px 2px; color: var(--muted); font-size: 12px; flex-wrap: wrap; }
.bench-legend .dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%; margin-right: 6px; }
.dot.us { background: var(--brand); }
.dot.akka { background: #8b5cf6; }
.dot.proto { background: #22d3ee; }
.bench-actions { display: flex; align-items: center; gap: 14px; margin-top: 18px; flex-wrap: wrap; }
.muted { color: var(--muted); font-size: 13px; }

.table-wrap { overflow-x: auto; border: 1px solid var(--line); border-radius: 14px; max-width: 100%; }
.data-table { width: 100%; border-collapse: collapse; font-size: 14px; min-width: 640px; }
.data-table th, .data-table td { padding: 12px 14px; text-align: left; border-bottom: 1px solid var(--line); }
.data-table th { background: var(--surface-2); color: var(--muted); font-weight: 600; font-size: 13px; }
.data-table tr:last-child td { border-bottom: 0; }
.data-table td.us { color: var(--brand); font-weight: 600; }

/* ---------- 架构 ---------- */
.arch-grid { display: grid; grid-template-columns: 1.2fr 1fr; gap: 28px; align-items: start; }
.layers { display: grid; gap: 10px; }
.layer {
  display: flex; align-items: center; gap: 16px;
  padding: 14px 18px;
  border: 1px solid var(--line);
  border-radius: 12px;
  background: var(--surface);
}
.layer-tag { font-size: 12px; color: var(--muted); min-width: 64px; }
.layer-name { font-weight: 600; font-size: 14px; }
.layer-desc { color: var(--muted); font-size: 12.5px; margin-left: auto; text-align: right; }
.arch-note { padding: 22px; border-radius: var(--radius); border: 1px solid var(--line); background: var(--surface); }
.arch-note h3 { margin: 0 0 12px; color: var(--heading); }
.arch-note ul { margin: 0 0 18px; padding-left: 20px; }
.arch-note li { color: var(--muted); font-size: 14px; margin-bottom: 8px; }
.arch-note b { color: var(--text); }

/* ---------- 用例 / 步骤 ---------- */
.usecase { padding: 20px; border-radius: 14px; border: 1px solid var(--line); background: var(--surface); }
.usecase-ico { font-size: 22px; margin-bottom: 10px; }
.usecase h3 { margin: 0 0 8px; font-size: 16px; color: var(--heading); }
.usecase p { margin: 0; color: var(--muted); font-size: 13.5px; }
.steps { display: grid; grid-template-columns: repeat(3, 1fr); gap: 16px; }
.step { padding: 22px; border-radius: 14px; border: 1px solid var(--line); background: var(--surface); position: relative; }
.step-no {
  display: inline-flex; align-items: center; justify-content: center;
  width: 28px; height: 28px; border-radius: 50%;
  background: rgba(79, 140, 255, 0.16); color: var(--brand);
  font-weight: 700; font-size: 13px; margin-bottom: 10px;
}
.step h3 { margin: 0 0 6px; font-size: 16px; color: var(--heading); }
.step p { margin: 0; color: var(--muted); font-size: 13.5px; }

/* ---------- 演示 ---------- */
.demo-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 24px; align-items: start; }
.demo-form { display: flex; gap: 10px; margin: 16px 0; }
.demo-form input {
  flex: 1;
  padding: 12px 14px;
  border-radius: 11px;
  border: 1px solid var(--line);
  background: var(--surface);
  color: var(--text);
  font-size: 15px;
}
.demo-form input:focus { outline: none; border-color: var(--brand); }
.demo-out {
  min-height: 84px;
  padding: 14px 16px;
  border-radius: 12px;
  border: 1px dashed var(--line-strong);
  background: var(--code-bg);
  color: #bcd2ff;
  font-family: "SF Mono", Menlo, Consolas, monospace;
  font-size: 13px;
  white-space: pre-wrap;
  word-break: break-word;
}
.demo-meta { color: var(--muted); font-size: 13px; margin-top: 10px; }
.pill { display: inline-block; padding: 3px 9px; border-radius: 999px; background: rgba(34, 197, 94, 0.12); color: #6ee7a8; font-size: 12px; }
.check-list { padding-left: 20px; color: var(--muted); font-size: 14px; }
.notice {
  padding: 14px 16px;
  border-radius: 12px;
  border: 1px solid rgba(79, 140, 255, 0.3);
  background: rgba(79, 140, 255, 0.08);
  color: var(--text);
  font-size: 14px;
}

.cta {
  display: flex; align-items: center; justify-content: space-between;
  gap: 24px; flex-wrap: wrap;
  padding: 30px;
  border-radius: var(--radius);
  border: 1px solid var(--line);
  background: linear-gradient(120deg, rgba(79, 140, 255, 0.12), rgba(139, 92, 246, 0.1)), var(--surface);
}
.cta h2 { margin: 0 0 6px; font-size: 24px; color: var(--heading); }
.cta p { margin: 0; color: var(--muted); }
.cta-actions { display: flex; gap: 12px; flex-wrap: wrap; }

/* ---------- 页面头 ---------- */
.page-hero { padding: 64px 0 12px; }
.page-hero h1 { font-size: clamp(30px, 4.4vw, 48px); margin: 6px 0 12px; letter-spacing: -0.025em; color: var(--heading); }
.page-hero p { color: var(--muted); font-size: 17px; max-width: 50em; margin: 0; }
.group-title { font-size: 20px; margin: 30px 0 14px; color: var(--heading); }

/* ---------- 模块 ---------- */
.module { padding: 18px; border-radius: 14px; border: 1px solid var(--line); background: var(--surface); }
.module-top { display: flex; align-items: center; justify-content: space-between; gap: 10px; margin-bottom: 6px; }
.module-name { font-weight: 700; color: var(--heading); }
.badge { padding: 2px 8px; border-radius: 999px; background: rgba(34, 197, 94, 0.12); color: #6ee7a8; font-size: 11px; }
.module-pkg { display: block; font-family: "SF Mono", Menlo, monospace; font-size: 12px; color: var(--brand); margin-bottom: 8px; }
.module p { margin: 0 0 10px; color: var(--muted); font-size: 13.5px; }
.module-layer { font-size: 11px; color: var(--muted); }

/* ---------- 时间线 ---------- */
.timeline { position: relative; padding-left: 22px; }
.timeline::before { content: ""; position: absolute; left: 5px; top: 6px; bottom: 6px; width: 2px; background: var(--line); }
.tl-item { position: relative; padding: 0 0 26px 20px; }
.tl-dot { position: absolute; left: -22px; top: 6px; width: 12px; height: 12px; border-radius: 50%; background: var(--line-strong); box-shadow: 0 0 0 4px var(--bg); }
.tl-item.done .tl-dot { background: var(--ok); }
.tl-item.current .tl-dot { background: var(--brand); box-shadow: 0 0 0 4px rgba(79, 140, 255, 0.2); }
.tl-phase { font-size: 12px; color: var(--brand); font-weight: 700; letter-spacing: 0.08em; }
.tl-body h3 { margin: 4px 0 6px; color: var(--heading); font-size: 19px; }
.tl-body p { margin: 0 0 8px; color: var(--muted); }
.tl-body ul { margin: 0; padding-left: 20px; color: var(--muted); font-size: 14px; }
.tl-body li { margin-bottom: 4px; }

/* ---------- 文档 ---------- */
.docs-layout { display: grid; grid-template-columns: 236px minmax(0, 1fr) 200px; gap: 32px; padding: 44px 0 72px; align-items: start; }
.docs-side { position: sticky; top: 84px; border: 1px solid var(--line); border-radius: 14px; padding: 12px; background: var(--surface); }
.side-search { margin-bottom: 10px; }
.side-group { color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.1em; margin: 14px 8px 6px; }
.docs-side a { display: block; padding: 7px 10px; border-radius: 9px; color: var(--muted); font-size: 14px; }
.docs-side a:hover { color: var(--text); background: var(--surface-2); }
.docs-side a.is-active { color: var(--heading); background: rgba(79, 140, 255, 0.14); }
.doc-toc { position: sticky; top: 84px; font-size: 13px; }
.toc-head { color: var(--muted); font-size: 11px; letter-spacing: 0.1em; text-transform: uppercase; margin-bottom: 10px; }
.doc-toc a { display: block; padding: 5px 10px; border-left: 2px solid var(--line); color: var(--muted); }
.doc-toc a:hover { color: var(--text); }
.doc-toc a.is-active { color: var(--brand); border-left-color: var(--brand); }
.crumb { display: flex; gap: 8px; align-items: center; color: var(--muted); font-size: 13px; margin-bottom: 14px; flex-wrap: wrap; }
.crumb a:hover { color: var(--brand); }
.crumb b { color: var(--text); font-weight: 500; }
.doc h1 { font-size: 36px; letter-spacing: -0.02em; margin: 0 0 10px; color: var(--heading); }
.doc .doc-lead { color: var(--muted); font-size: 17px; margin: 0 0 24px; }
.doc h2 { font-size: 23px; margin: 40px 0 12px; padding-top: 10px; border-top: 1px solid var(--line); color: var(--heading); scroll-margin-top: 84px; }
.doc h3 { font-size: 17px; margin: 22px 0 8px; color: var(--heading); }
.doc p, .doc li { color: var(--text); }
.doc ul { padding-left: 22px; }
.doc a { color: var(--brand); }
.doc code.inline { padding: 2px 6px; border-radius: 6px; background: var(--surface-2); font-family: "SF Mono", Menlo, monospace; font-size: 0.92em; color: var(--brand); }
.doc .code { margin: 16px 0; }
.prev-next { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; margin-top: 48px; }
.pn {
  display: flex; flex-direction: column; gap: 4px;
  padding: 14px 16px;
  border-radius: 12px;
  border: 1px solid var(--line);
  background: var(--surface);
}
.pn:hover { border-color: var(--brand); }
.pn span { color: var(--muted); font-size: 12px; }
.pn b { font-size: 14px; color: var(--heading); }
.pn.next { text-align: right; }

.doc-cards { display: grid; grid-template-columns: repeat(3, 1fr); gap: 16px; }
.doc-card { display: block; padding: 20px; border-radius: 14px; border: 1px solid var(--line); background: var(--surface); transition: border-color .16s ease, transform .16s ease; }
.doc-card:hover { border-color: var(--line-strong); transform: translateY(-2px); }
.doc-card .k { color: var(--brand); font-size: 11px; letter-spacing: 0.1em; text-transform: uppercase; }
.doc-card h3 { margin: 8px 0 6px; font-size: 17px; color: var(--heading); }
.doc-card p { margin: 0; color: var(--muted); font-size: 13px; }

/* ---------- 页脚 ---------- */
.footer { margin-top: 40px; border-top: 1px solid var(--line); background: var(--bg-soft); }
.footer-inner { display: flex; justify-content: space-between; gap: 40px; padding: 44px 0 28px; flex-wrap: wrap; }
.footer-brand { display: flex; gap: 12px; max-width: 360px; }
.footer-title { font-weight: 700; font-size: 17px; color: var(--heading); }
.footer-desc { color: var(--muted); font-size: 13px; }
.footer-note { color: var(--muted); font-size: 12px; margin-top: 4px; }
.footer-cols { display: flex; gap: 56px; flex-wrap: wrap; }
.footer-col { display: flex; flex-direction: column; gap: 8px; }
.footer-col a { color: var(--muted); font-size: 14px; }
.footer-col a:hover { color: var(--text); }
.footer-head { color: var(--heading); font-size: 13px; font-weight: 600; margin-bottom: 2px; }
.footer-bottom { display: flex; justify-content: space-between; padding: 16px 0 30px; border-top: 1px solid var(--line); color: var(--muted); font-size: 13px; flex-wrap: wrap; gap: 8px; }

/* ---------- 404 ---------- */
.notfound { padding: 110px 0; text-align: center; }
.nf-code { font-size: 96px; font-weight: 800; letter-spacing: -0.04em; background: linear-gradient(120deg, var(--brand), var(--brand-2)); -webkit-background-clip: text; background-clip: text; color: transparent; }
.notfound h1 { font-size: 32px; margin: 4px 0 10px; color: var(--heading); }
.notfound p { color: var(--muted); font-size: 16px; }
.nf-actions { display: flex; gap: 12px; justify-content: center; flex-wrap: wrap; margin-top: 22px; }

/* ---------- 搜索面板 ---------- */
.search-overlay {
  position: fixed;
  inset: 0;
  z-index: 120;
  background: rgba(3, 7, 18, 0.62);
  backdrop-filter: blur(6px);
  display: flex;
  align-items: flex-start;
  justify-content: center;
  padding-top: 12vh;
}
.search-overlay[hidden] { display: none; }
.search-panel {
  width: min(680px, 92vw);
  border-radius: 16px;
  border: 1px solid var(--line);
  background: var(--surface);
  box-shadow: 0 40px 90px -30px rgba(0, 0, 0, 0.65);
  overflow: hidden;
}
#search-input {
  width: 100%;
  padding: 18px 20px;
  border: 0;
  border-bottom: 1px solid var(--line);
  background: transparent;
  color: var(--text);
  font-size: 16px;
  outline: none;
}
.search-results { max-height: 52vh; overflow: auto; }
.sr-item {
  display: grid;
  grid-template-columns: 1fr auto;
  gap: 2px 12px;
  padding: 11px 18px;
  border-bottom: 1px solid var(--line);
}
.sr-item:last-child { border-bottom: 0; }
.sr-item.is-sel, .sr-item:hover { background: rgba(79, 140, 255, 0.12); }
.sr-title { font-size: 14px; font-weight: 600; color: var(--heading); }
.sr-group { font-size: 11px; color: var(--brand); }
.sr-desc { grid-column: 1 / -1; font-size: 12.5px; color: var(--muted); }
.sr-empty { padding: 28px 18px; text-align: center; color: var(--muted); font-size: 14px; }
.search-hint { display: flex; gap: 16px; padding: 10px 18px; border-top: 1px solid var(--line); color: var(--muted); font-size: 12px; flex-wrap: wrap; }

/* ---------- 响应式 ---------- */
@media (max-width: 1120px) {
  .docs-layout { grid-template-columns: 220px minmax(0, 1fr); }
  .doc-toc { display: none; }
}
@media (max-width: 960px) {
  .hero-grid, .demo-grid, .arch-grid { grid-template-columns: 1fr; gap: 28px; }
  .grid-4 { grid-template-columns: repeat(2, 1fr); }
  .steps { grid-template-columns: 1fr; }
  .docs-layout { grid-template-columns: 1fr; }
  .docs-side { position: static; }
  .layer-desc { display: none; }
  .bench-head, .bench-row { grid-template-columns: 96px 1fr 1fr 1fr; gap: 8px; }
  .bench-name { font-size: 12px; }
}
@media (max-width: 760px) {
  .nav { display: none; }
  .nav.is-open {
    display: flex;
    position: absolute;
    top: 64px; left: 0; right: 0;
    flex-direction: column;
    align-items: stretch;
    padding: 12px 4vw 18px;
    background: var(--bg);
    border-bottom: 1px solid var(--line);
  }
  .nav.is-open .nav-link { padding: 12px; }
  .nav-toggle { display: inline-flex; }
  .search-trigger kbd { display: none; }
  .grid-3, .grid-4, .doc-cards { grid-template-columns: 1fr; }
  .stats { grid-template-columns: repeat(2, 1fr); }
  .hero { padding-top: 56px; }
  .bench-head, .bench-row { grid-template-columns: 1fr; }
  .bench-head > div:not(.bench-name) { display: none; }
  .bench-track { height: 22px; }
  .prev-next { grid-template-columns: 1fr; }
  .footer-cols { gap: 32px; }
  .nav-cta { display: none; }
}
"""

/// 内嵌脚本：主题、搜索、目录、高亮、标签页、复制与演示。
let SITE_JS = """
(function () {
  'use strict';

  var root = document.documentElement;

  // ---------- 主题 ----------
  var themeBtn = document.getElementById('theme-toggle');
  function currentTheme() {
    return root.getAttribute('data-theme') === 'light' ? 'light' : 'dark';
  }
  function setTheme(t) {
    root.setAttribute('data-theme', t);
    try { localStorage.setItem('cactor-theme', t); } catch (e) {}
    if (themeBtn) {
      themeBtn.setAttribute('aria-label', t === 'light' ? '切换到深色主题' : '切换到浅色主题');
    }
  }
  if (themeBtn) {
    themeBtn.addEventListener('click', function () {
      setTheme(currentTheme() === 'light' ? 'dark' : 'light');
    });
  }

  // ---------- 移动端导航 ----------
  var nav = document.getElementById('site-nav');
  var navToggle = document.querySelector('.nav-toggle');
  if (nav && navToggle) {
    navToggle.addEventListener('click', function () {
      var open = nav.classList.toggle('is-open');
      navToggle.setAttribute('aria-expanded', open ? 'true' : 'false');
    });
  }

  // ---------- 代码高亮（无正则、无外部依赖）----------
  var KW = {};
  ['import','package','public','private','protected','internal','func','let','var','enum','class','struct','interface','case','match','if','else','while','for','in','return','new','init','static','where','true','false','None','Some','this','super','spawn','synchronized','try','catch','throw','as','is','break','continue','type','const','open','macro','foreign','operator'].forEach(function (k) { KW[k] = 1; });

  function esc(s) {
    return s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  }
  function isIdStart(c) {
    return (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c === 95 || c > 127;
  }
  function isIdPart(c) {
    return isIdStart(c) || (c >= 48 && c <= 57);
  }
  function highlight(code) {
    var out = '';
    var i = 0;
    var n = code.length;
    var NEWLINE = 10;
    var BACKSLASH = 92;
    while (i < n) {
      var c = code.charCodeAt(i);
      // 行注释
      if (c === 47 && code.charCodeAt(i + 1) === 47) {
        var j = i;
        while (j < n && code.charCodeAt(j) !== NEWLINE) { j++; }
        out += '<span class="tok-com">' + esc(code.slice(i, j)) + '</span>';
        i = j;
      // 字符串
      } else if (c === 34 || c === 39) {
        var q = c;
        var k = i + 1;
        while (k < n) {
          var d = code.charCodeAt(k);
          if (d === BACKSLASH) { k += 2; continue; }
          if (d === q) { k++; break; }
          k++;
        }
        out += '<span class="tok-str">' + esc(code.slice(i, k)) + '</span>';
        i = k;
      // 数字
      } else if (c >= 48 && c <= 57) {
        var m = i;
        while (m < n) {
          var e = code.charCodeAt(m);
          if ((e >= 48 && e <= 57) || e === 46 || e === 95) { m++; } else { break; }
        }
        out += '<span class="tok-num">' + esc(code.slice(i, m)) + '</span>';
        i = m;
      // 标识符 / 关键字
      } else if (isIdStart(c)) {
        var p = i + 1;
        while (p < n && isIdPart(code.charCodeAt(p))) { p++; }
        var word = code.slice(i, p);
        if (KW[word]) {
          out += '<span class="tok-kw">' + esc(word) + '</span>';
        } else if (word.charCodeAt(0) >= 65 && word.charCodeAt(0) <= 90) {
          out += '<span class="tok-type">' + esc(word) + '</span>';
        } else {
          out += '<span class="tok-id">' + esc(word) + '</span>';
        }
        i = p;
      } else {
        out += esc(code[i]);
        i++;
      }
    }
    return out;
  }
  document.querySelectorAll('.code code').forEach(function (el) {
    var text = el.textContent || '';
    if (text.length > 0) {
      el.innerHTML = highlight(text);
    }
  });

  // ---------- 复制 ----------
  function copyText(text, btn) {
    var done = function () {
      var old = btn.textContent;
      btn.textContent = '已复制';
      setTimeout(function () { btn.textContent = old; }, 1200);
    };
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(done, done);
    } else {
      done();
    }
  }
  document.querySelectorAll('.code-copy').forEach(function (btn) {
    btn.addEventListener('click', function () {
      var box = btn.closest('.code');
      var code = box ? box.querySelector('code') : null;
      if (code) { copyText(code.textContent || '', btn); }
    });
  });
  document.querySelectorAll('.copy-btn').forEach(function (btn) {
    btn.addEventListener('click', function () {
      copyText(btn.getAttribute('data-copy') || '', btn);
    });
  });

  // ---------- 代码标签页 ----------
  document.querySelectorAll('[data-tabs]').forEach(function (tabsRoot) {
    var tabs = tabsRoot.querySelectorAll('[data-tab]');
    var panels = tabsRoot.querySelectorAll('[data-panel]');
    tabs.forEach(function (tab) {
      tab.addEventListener('click', function () {
        var key = tab.getAttribute('data-tab');
        tabs.forEach(function (t) { t.classList.toggle('is-active', t === tab); });
        panels.forEach(function (p) { p.classList.toggle('is-active', p.getAttribute('data-panel') === key); });
      });
    });
  });

  // ---------- 本页目录 + 滚动高亮 ----------
  var tocBox = document.getElementById('toc-links');
  var article = document.querySelector('.doc');
  if (tocBox && article) {
    var heads = article.querySelectorAll('h2[id]');
    var html = '';
    heads.forEach(function (h) {
      html += '<a href="#' + h.id + '">' + esc(h.textContent || '') + '</a>';
    });
    tocBox.innerHTML = html;
    var links = tocBox.querySelectorAll('a');
    var spy = function () {
      var y = window.scrollY + 130;
      var cur = -1;
      heads.forEach(function (h, idx) { if (h.offsetTop <= y) { cur = idx; } });
      links.forEach(function (a, idx) { a.classList.toggle('is-active', idx === cur); });
    };
    window.addEventListener('scroll', spy, { passive: true });
    spy();
  }

  // ---------- 全局搜索 ----------
  var overlay = document.getElementById('search-overlay');
  var input = document.getElementById('search-input');
  var results = document.getElementById('search-results');
  var data = window.__CActorDocs__ || [];
  var items = [];
  var sel = 0;

  function escQ(s) {
    return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;');
  }
  function renderSearch(q) {
    var ql = (q || '').toLowerCase();
    items = data.filter(function (d) {
      var hay = (d.t + ' ' + d.g + ' ' + d.d + ' ' + d.s).toLowerCase();
      return !ql || hay.indexOf(ql) >= 0;
    });
    sel = 0;
    if (!items.length) {
      results.innerHTML = '<div class="sr-empty">没有匹配的文档</div>';
      return;
    }
    var out = '';
    for (var i = 0; i < items.length; i++) {
      var d = items[i];
      out += '<a class="sr-item' + (i === 0 ? ' is-sel' : '') + '" href="' + escQ(d.s) + '">'
        + '<span class="sr-title">' + escQ(d.t) + '</span>'
        + '<span class="sr-group">' + escQ(d.g) + '</span>'
        + '<span class="sr-desc">' + escQ(d.d) + '</span></a>';
    }
    results.innerHTML = out;
  }
  function markSel() {
    var nodes = results.querySelectorAll('.sr-item');
    nodes.forEach(function (n, idx) { n.classList.toggle('is-sel', idx === sel); });
    if (nodes[sel]) { nodes[sel].scrollIntoView({ block: 'nearest' }); }
  }
  function openSearch() {
    if (!overlay || !input) { return; }
    overlay.removeAttribute('hidden');
    input.value = '';
    renderSearch('');
    input.focus();
  }
  function closeSearch() {
    if (overlay) { overlay.setAttribute('hidden', ''); }
  }
  document.querySelectorAll('.search-trigger').forEach(function (btn) {
    btn.addEventListener('click', openSearch);
  });
  if (overlay) {
    overlay.addEventListener('click', function (ev) {
      if (ev.target === overlay) { closeSearch(); }
    });
  }
  if (input) {
    input.addEventListener('input', function () { renderSearch(input.value); });
    input.addEventListener('keydown', function (ev) {
      if (ev.key === 'ArrowDown') {
        ev.preventDefault();
        sel = Math.min(sel + 1, items.length - 1);
        markSel();
      } else if (ev.key === 'ArrowUp') {
        ev.preventDefault();
        sel = Math.max(sel - 1, 0);
        markSel();
      } else if (ev.key === 'Enter') {
        ev.preventDefault();
        if (items[sel]) { window.location.href = items[sel].s; }
      } else if (ev.key === 'Escape') {
        closeSearch();
      }
    });
  }
  document.addEventListener('keydown', function (ev) {
    if ((ev.metaKey || ev.ctrlKey) && (ev.key === 'k' || ev.key === 'K')) {
      ev.preventDefault();
      openSearch();
    } else if (ev.key === 'Escape') {
      closeSearch();
    }
  });

  // ---------- 在线演示 ----------
  var form = document.getElementById('demo-form');
  var demoInput = document.getElementById('demo-text');
  var out = document.getElementById('demo-out');
  var meta = document.getElementById('demo-meta');
  if (form && demoInput && out) {
    form.addEventListener('submit', function (ev) {
      ev.preventDefault();
      var text = (demoInput.value || '').trim();
      if (!text) { out.textContent = '请输入一条消息。'; return; }
      out.textContent = '发送中...';
      fetch('/api/echo', {
        method: 'POST',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded;charset=UTF-8' },
        body: 'text=' + encodeURIComponent(text)
      }).then(function (res) { return res.json(); }).then(function (resp) {
        out.textContent = ['reply   : ' + resp.reply, 'actor   : ' + resp.actor, 'seq     : ' + resp.seq].join(String.fromCharCode(10));
        if (meta) { meta.textContent = '该 Actor 已串行处理 ' + resp.processed + ' 条消息 · 邮箱模型：一次一条'; }
      }).catch(function () {
        out.textContent = '请求失败：请确认服务正在运行。';
      });
    });
  }
})();
"""
