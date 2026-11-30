/*
 * CActor 官网入口（Lou Web 框架）
 *
 * 路由：
 *   /                     首页
 *   /benchmarks           基准测试
 *   /ecosystem            模块生态
 *   /roadmap              路线图
 *   /docs                 文档索引
 *   /docs/:slug           文档详情（未知 slug 返回带样式的 404）
 *   /api/health           健康检查
 *   /api/stats            站点与演示统计
 *   /api/echo             POST/GET 串行 Actor 演示
 *   /css/site.css         内嵌样式
 *   /js/site.js           内嵌脚本
 *   /assets/logo.svg      Logo
 *   /favicon.svg          favicon
 *   /robots.txt           爬虫规则
 *
 * 环境变量：CACTOR_SITE_HOST（默认 0.0.0.0）、CACTOR_SITE_PORT（默认 8080）。
 */
package cactor_website

import std.env.getVariable
import std.convert.*
import lou.*
import lou.middleware.exception.recovery
import lou.middleware.accesslog.accesslog
import lou.middleware.requestid.requestid
import lou.middleware.compress.compress
import lou.middleware.security.security

main() {
    let app = Lou([
        withHost(readEnv("CACTOR_SITE_HOST", "0.0.0.0")),
        withPort(readPort()),
        withShowBanner(),
        withShowRoutes()
    ])

    // recovery 放在最外层，保证异常能转成统一错误响应；compress 让文档页更省带宽。
    app.use(recovery())
    app.use(accesslog())
    app.use(requestid())
    app.use(security())
    app.use(compress())

    app.get("/", { ctx => ctx.html(landingPage()) })
    app.get("/benchmarks", { ctx => ctx.html(benchmarksPage()) })
    app.get("/ecosystem", { ctx => ctx.html(ecosystemPage()) })
    app.get("/roadmap", { ctx => ctx.html(roadmapPage()) })
    app.get("/docs", { ctx => ctx.html(docsIndexPage()) })
    app.get("/docs/:slug", handleDoc)

    app.get("/api/health", handleHealth)
    app.get("/api/stats", handleStats)
    app.all("/api/echo", handleEcho)

    app.get("/css/site.css", serveCss)
    app.get("/js/site.js", serveJs)
    app.get("/assets/logo.svg", serveLogo)
    app.get("/favicon.svg", serveLogo)
    app.get("/robots.txt", serveRobots)

    app.listen()
}

/// 文档详情：未知 slug 返回 404（HTTP 状态码与页面都正确）
func handleDoc(ctx: LouHttpContext): Unit {
    let slug = ctx.param("slug")
    match (findDoc(slug)) {
        case Some(doc) => ctx.html(docPage(doc, slug))
        case None => ctx.htmlWithCode(404u16, notFoundPage())
    }
}

func serveCss(ctx: LouHttpContext): Unit {
    ctx.contentType("text/css; charset=utf-8").writeString(SITE_CSS)
}

func serveJs(ctx: LouHttpContext): Unit {
    ctx.contentType("application/javascript; charset=utf-8").writeString(SITE_JS)
}

func serveLogo(ctx: LouHttpContext): Unit {
    ctx.contentType("image/svg+xml; charset=utf-8").writeString(LOGO_SVG)
}

func serveRobots(ctx: LouHttpContext): Unit {
    ctx.contentType("text/plain; charset=utf-8").writeString("User-agent: *\nAllow: /\n")
}

func readPort(): UInt16 {
    let raw = readEnv("CACTOR_SITE_PORT", "8080")
    match (UInt16.tryParse(raw)) {
        case Some(v) => v
        case None => 8080
    }
}

func readEnv(key: String, fallback: String): String {
    var out = fallback
    match (getVariable(key)) {
        case Some(v) =>
            if (v.size > 0) {
                out = v
            }
        case None => ()
    }
    out
}
