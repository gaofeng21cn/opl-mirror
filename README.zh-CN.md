<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/branding/opl-mirror-logo-dark.webp" />
    <source media="(prefers-color-scheme: light)" srcset="assets/branding/opl-mirror-logo.webp" />
    <img src="assets/branding/opl-mirror-logo.webp" alt="OPL Mirror logo" width="132" decoding="async" />
  </picture>
</p>

<p align="center"><a href="./README.md">English</a> | <strong>简体中文</strong></p>

<h1 align="center">OPL Mirror</h1>

<p align="center"><strong>纯 Go 零第三方依赖的软件分发与版本感知边缘镜像网关。</strong></p>

OPL Mirror（`opl-mirror`）是一个基于纯 Go 标准库实现（**零外部模块依赖**）的轻量级软件分发与制品缓存边缘网关。编译后仅单个 ~7.5 MiB 静态二进制，常驻内存 `10–18 MiB`。只需一份声明式 `opl_mirror_routes.v2` JSON 配置，即可在 `1–2 GiB` 内存的边缘云主机上托管具备自淘汰与静默预热能力的 **GitHub Releases、macOS Sparkle `appcast.xml` 自动更新源、Electron/Tauri 安装包、移动端大型运行时归档包、Git Raw 目录以及 GHCR/OCI 公开容器镜像层**。

作为 **One Person Lab** 软件交付基础设施四件套（`opl-release` 发版控制面 &rarr; `opl-catalog` 签名包目录 &rarr; **`opl-mirror` 边缘分发网关** &rarr; `opl-status` 可用性与成本观测）中的边缘分发底座，`opl-mirror` 在代码层保持 **100% 零业务耦合**，任何开源或商业团队均可直接开箱部署。

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/branding/opl-mirror-overview-dark.webp" />
    <source media="(prefers-color-scheme: light)" srcset="assets/branding/opl-mirror-overview.webp" />
    <img src="assets/branding/opl-mirror-overview.webp" alt="OPL Mirror 版本感知边缘分发网关总览图" width="100%" decoding="async" loading="lazy" />
  </picture>
</p>

## 核心解决什么痛点？

- **通用反向代理（`Nginx` / `Caddy`）不懂软件发版语义**：无法按 SemVer / CalVer 自动保留最近 `N` 个正式版并清理历史大包，无法在不破坏 Ed25519 签名的前提下重写 Sparkle `appcast.xml` 下载地址，无法将 `/releases/latest/download/App-1.2.0.dmg` 与 `/releases/v1.2.0/App-1.2.0.dmg` 归并去重，也无法自动换取 GHCR 匿名拉取令牌或响应 GitHub Release 发版 Webhook 静默预热。
- **重型制品库（`Nexus` / `Artifactory` / `Harbor`）资源开销过大**：动辄需要数 GiB 的 JVM、PostgreSQL 与 Redis 内存，难以塞进轻量边缘节点，且不原生适配桌面端/移动端自动更新流与安装引导脚本重写。

## 核心架构能力

- **版本感知双层缓存（`Hot` + `Heavy`）与自动瘦身**：将高频可变清单与安装脚本（`Hot`，默认 `2 GiB`）同大体积安装包、`.tar.zst` 运行时包与 OCI 镜像层（`Heavy`，默认 `6 GiB`）物理隔离；按路由自动推导 `Keep-Latest-N` 版本保留策略（通过 `calver_migration_max_major` 原生支持从日历版本号向语义化版本号平滑迁移），并在宿主机可用磁盘低于 `-min-free-bytes` 时自动熔断写盘（`BYPASS-LOW-DISK`）。
- **零磁盘元数据读取与内核级 `sendfile(2)` 零拷贝**：命中缓存（含客户端 `512 KiB` HTTP `Range` 并发测速探针与断点续传）时直接读取内存 `cacheIndex`（每次 `HIT` 零 `.meta.json` 磁盘读取），未限速路径自动透传 `io.ReaderFrom` 触发内核 `sendfile(2)`，并支持可选的 Nginx `X-Accel-Redirect` 零用户态文件卸载。
- **多协议声明式路由引擎（`opl_mirror_routes.v2`，向下兼容 `dl_cache_routes.v2` 与 `opl_dl_routes.v1`）**：
  - `github_release`：重写 Sparkle `appcast.xml` `<enclosure url="...">` 前缀且保证 `sparkle:edSignature` 签名字节零改动；自动归并 `/latest/download/` 带版本号大包；支持 `nightly` 构建直通不落盘（`BYPASS-NIGHTLY`）。
  - `oci_public`：透明代理 GHCR / OCI `v2` 匿名令牌换取，并对 Manifest 与 Layer Blob 执行 `sha256` 摘要落盘校验。
  - `raw_tree` 与 `channels`：白名单化 Git Raw 树代理，以及支持离线本地目录（`HIT-LOCAL`）或远端上游的 `stable` / `canary` / `snapshots` 频道清单服务。
  - `template`：固定 Authority 防 SSRF 的命名正则路由，支持 `${PUBLIC_ORIGIN}` 安装脚本源站地址动态改写。
  - `direct_downloads`：基于 GitHub REST API 或 Atom Feed 自动解析最新平台安装包并返回 `302` 跳转的 `/download/<id>` 固定直链。
  - `runtime_deps`：可选的可插拔运行时工具链（npm、Homebrew Cask、GitHub CLI）SHA-256 锁定镜像插件。
- **双波次有界并发预热与发版秒级联动**：内置 `workers=4` 并发预热池，自动解析频道清单中的结构化复合指针（`mirror_base_path` + `*_asset`），支持不可变大文件到期前 `HEAD` / 1 字节 `Range: bytes=0-0` 零流量校验续期、`POST /_/prewarm` Bearer 鉴权防抖合并队列（支持执行中二次补跑），以及可选只读 GitHub API 令牌（`5000 次/小时` 配额与 `401` 自动匿名回退）。
- **生产护栏与可观测性**：内置全局令牌桶出口带宽限流（默认 `140 Mbps`）、单 IP 并发连接护栏（超限返回 `429`）、`SIGHUP` 零停机路由热重载、`/healthz` 状态快照与 `/metrics` Prometheus/OpenMetrics 指标端点。

## 快速上手

```bash
# 1. 编译纯静态单二进制（零第三方依赖）
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o opl-mirror ./cmd/opl-mirror

# 2. 离线校验声明式路由配置
./opl-mirror -routes-file configs/examples/desktop-sparkle-electron.json -validate-routes

# 3. 启动边缘镜像网关
./opl-mirror \
  -listen 127.0.0.1:18080 \
  -cache-dir ./var/opl-mirror \
  -routes-file configs/examples/desktop-sparkle-electron.json \
  -prewarm-token "replace-with-random-secret"
```

在 GitHub Release 发布工作流末尾异步触发边缘节点秒级热缓存：

```bash
curl -fsS -X POST http://127.0.0.1:18080/_/prewarm \
  -H "Authorization: Bearer replace-with-random-secret" \
  -H "Content-Type: application/json" \
  -d '{"repo":"acme-labs/acme-desktop","source":"release:v1.2.0"}'
```

零停机热重载路由配置：

```bash
kill -HUP $(pidof opl-mirror)
```

## 目录结构

```text
opl-mirror/
├── cmd/opl-mirror/               # CLI 入口、SIGHUP 热重载、5 分钟磁盘对账循环
├── internal/
│   ├── config/                   # opl_mirror_routes.v2 编译器与固定 Authority 防 SSRF 校验
│   ├── cache/                    # Hot/Heavy 双层存储、内存索引、sendfile/X-Accel-Redirect、版本淘汰
│   ├── router/                   # 多协议路由器、Sparkle appcast 无损重写、/download/<id> 直链解析
│   ├── prewarm/                  # 双波次并发预热池、结构化频道指针发现、防抖 Webhook 队列
│   ├── guardrails/               # 全局令牌桶出口限流与单 IP 并发门卫
│   ├── telemetry/                # /healthz JSON 快照与 /metrics Prometheus 指标导出
│   ├── providers/                # 可插拔 Provider 接口与可选 runtimedeps 摘要锁定插件
│   └── server/                   # 统一 HTTP 处理器与原子路由热加载
├── configs/
│   ├── schema/                   # JSON Schema (opl_mirror_routes.v2.schema.json)
│   └── examples/                 # 最小 CLI、桌面 Sparkle/Electron、多产品全功能三套示例配置
└── deploy/                       # systemd、Caddy、Nginx X-Accel-Redirect 与 GitHub Actions 模板
```

## 开源协议

基于 [Apache License 2.0](./LICENSE) 许可开源，版权与归属声明见 [NOTICE](./NOTICE)。
