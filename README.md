# x-post-core

x-archive 的纯业务核心：**不认识 HTTP 框架，也不认识窗口系统**。

lib 名是 `xarch`（两端源码都写 `use xarch::...`），package 名是 `x-post-core`。
已发布到 [crates.io](https://crates.io/crates/x-post-core)，两个前端通过版本依赖引用这一层：

```toml
# Cargo.toml — lib 名是 xarch，所以源码里 use xarch::...
xarch = { package = "x-post-core", version = "0.1" }
```

```
x-post-core (crate "xarch")
   ├── x-posts-manager  ← Web 版：axum + 内嵌 Vue
   └── x-archive-native ← 原生版：egui 窗口（Windows / Android）
```

本地同时改核心库和前端时，可在前端仓库的 `.cargo/config.toml`（不入库）里加：

```toml
[patch.crates-io]
x-post-core = { path = "../x-post-core" }
```

## 模块

| 模块 | 职责 |
|---|---|
| `model` | 帖子模型、文本解析 |
| `store` | `<root>/_data/posts.json` 索引读写、媒体落盘状态 |
| `queue` | 下载任务队列与状态机（404/410 才标失效，403 只重试） |
| `thumb` | 预览图取图与回退（`load()` 返回 `Thumb`，不碰 HTTP 响应） |
| `archive` | `.xarc` 流式归档（可选密码） |
| `xapi` | cURL 解析与远端抓取 |
| `config` | 根目录与配置 |
| `util` | 日志、时间戳等 |
| `view` | 展示层判定：`PostState` / `BadgeKind` / `JobState` / `Filter`，两端共用 |

## 约定

- 业务规则只写在这里，两个前端都不该出现「什么算已存档」这类判断。
- Web 侧的 HTTP 响应封装（缩略图转 Response）在 `x-posts-manager/src/api.rs`，不进核心库。
- Android 专属的 JNI 抽帧在 `android_thumb`，桌面端整块不编译。
- 构建：`RUSTC_WRAPPER= cargo test --offline`（本机 cargo 配了 sccache，受限环境会失败）。
