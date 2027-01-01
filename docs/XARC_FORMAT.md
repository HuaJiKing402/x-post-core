# XARC 文件格式规范 v1

> 对应实现：`src/archive.rs`（`ArchiveWriter` / `ArchiveReader`）。
> 魔数 `XARC`，版本号 1。本文以 v1 实测代码为准。

XARC 是 x-archive 的导出归档格式：**文件头 80 字节明文，其后所有内容（含尾标记）为一个顺序流**，可整体加密。没有中央目录，边写边传，不要求输出流可 seek（兼容 Android SAF）。

## 0. 总体结构

```
+------------------+
| 文件头 80B（明文） |
+------------------+
| 条目 1：meta.json |   <- 必须是第一条，kind=1
| 条目 2..N：md/媒体 |
| 条目 N+1：index   |   <- kind=5，由 finish() 写入
| 尾标记 32B        |   <- "XACE" + 校验数字
+------------------+
```

"文件头之后的所有内容"是一个统一的字节流：

- **未加密归档**：直接就是上述内容的明文字节。
- **加密归档**：该流被切成 ≤ 65519 字节的块，逐块加密后按 `[u16 LE 密文长度][密文]` 排列。长度字段属于流的一部分。

## 1. 文件头（80 字节，明文，全部小端）

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | magic | `XARC`（0x58 0x41 0x52 0x43） |
| 4 | 2 | version | u16，必须为 1 |
| 6 | 2 | header_len | u16，必须为 80 |
| 8 | 4 | flags | u32。bit0=加密（其余保留，须按未知位忽略处理） |
| 12 | 1 | kdf_id | 0=未加密；1=Argon2 |
| 13 | 4 | kdf_mem_kib | u32。当前 32768（32 MiB） |
| 17 | 4 | kdf_time | u32。当前 3 |
| 21 | 1 | kdf_parallel | u8。当前 2 |
| 22 | 16 | salt | 加密时的 KDF 盐（未加密为全 0） |
| 38 | 16 | base_nonce | 加密时的 nonce 基值（未加密为全 0） |
| 54 | 8 | key_check | 密钥校验值（见 §2） |
| 62 | 2 | volume_index | u16。分卷序号，当前固定 0 |
| 64 | 2 | volume_total | u16。分卷总数，当前固定 1 |
| 66 | 14 | — | 保留，写 0 |

读者校验：magic、version=1、header_len=80；`flags` 加密位为 1 时 `kdf_id` 必须为 1。

## 2. 加密

- **KDF**：Argon2（`version 0x13`），参数取自文件头，输出 32 字节密钥；输入为密码 UTF-8 字节 + 16B salt。
- **密码校验**：`key_check = HMAC-SHA256(key, "xarc-check") 前 8 字节`。打开归档时先比对 key_check，密码错误在解密任何数据之前就能报出。
- **块加密**：XChaCha20-Poly1305。
  - nonce = `base_nonce(16B) || counter(u64 LE)`，共 24 字节；counter 从 0 开始，**整个归档统一递增**（不按条目重置）。
  - AAD = 完整 80 字节文件头。因此头部任何一字节被改，第一块解密即失败。
  - 明文块上限 `CHUNK = 64 KiB − 17 = 65519`；密文块 = 明文 + 16B tag = 65535，恰好塞进 u16 长度前缀。
- **完整性**：明文包用帧头/index 里的 CRC32 查损坏；加密包由 AEAD tag 同时查篡改与损坏。

## 3. 条目帧

每个条目 = 帧头 + 负载，全部走 §0 的统一流（加密归档中帧头也会被切块加密）：

| 顺序 | 长度 | 字段 | 说明 |
|---|---:|---|---|
| 1 | 1 | kind | u8，见下表 |
| 2 | 1 | method | u8：0=store（原样），1=deflate |
| 3 | 2 | flags | u16，当前为 0 |
| 4 | 2 | name_len | u16，路径字节数 |
| 5 | name_len | name | UTF-8 路径 |
| 6 | 8 | orig_size | u64，**原始**（解压后）字节数 |
| 7 | 8 | stored_size | u64，**落盘**（可能压缩后）字节数 |
| 8 | 4 | crc32 | u32，见下述规则 |

帧头定长部分共 26 字节 + 路径。

**kind 取值**：1=meta（JSON 元数据）、2=md（帖子 Markdown）、3=media（原媒体）、4=thumb（缩略图）、5=index（条目索引）。

**crc32 规则**：始终是对**原始数据**（deflate 解压后）的 CRC-32。

- deflate 条目（meta/md/index/thumb）：帧头 crc 即权威值。
- store 流式条目（媒体）：写帧时 crc 尚未算完，**帧头 crc 恒为 0**，权威 CRC 在末尾的 `index.json` 里。读取方读完 index 后用 index 的 CRC 校验流式条目。

**路径规则**（写入与读取双向校验）：

- 非空，≤ 4096 字节；
- 不以 `/` 开头；不含 `\`、不含 NUL；
- 任何一段不得为 `..` 或 `.`（防路径穿越）。

**负载**：`stored_size` 字节。method=1 时为 deflate 流（默认压缩级别），解压后应为 `orig_size` 字节。

## 4. 条目布局约定

实际导出顺序：

1. **第一条必须是 meta**：`meta.json`，kind=1，method=1（deflate）。`ArchiveReader::open` 强制校验，并从中解析出帖子列表返回给调用方。
2. 其后为 md / media / thumb 条目，顺序不限：
   - md：`{sn}/status/{id}.md`，kind=2，deflate；
   - 媒体：如 `{sn}/status/{id}_01.jpg`，kind=3，method=store（流式写入，不整读进内存）；
   - 缩略图：kind=4，deflate。
3. **最后一条是 index**：`xarc/index.json`，kind=5，method=1，由 `finish()` 写入。

### 4.1 meta.json（kind=1）

JSON，结构 `Meta`（独立导出的 JSON 文件与归档内共用）：

```json
{
  "schema": "x-likes-meta",
  "version": 1,
  "exported_at": "2026-12-09T00:00:00Z",
  "app_version": "0.1.0",
  "post_count": 1,
  "posts": [ ... ],
  "source": null,
  "scope": "all",
  "media_count": 1
}
```

- `missing_media: string[]`、`source`、`scope`、`media_count` 可缺省（旧文件兼容）。
- `posts[]` 元素为 `Post`：`id, sn, name, text, iso, date, fav, rt, reply, views, media[], imported_at, gone`；`imported_at`、`gone` 缺省时分别读成空串 / false。
- `media[]` 元素为 `Media`：`kind("photo"|"video"), best, ext, w, h, bitrate, thumb`（thumb 仅视频/动图有官方封面直链，照片为空）。

### 4.2 index.json（kind=5）

JSON 数组，每项：

```json
{ "path": "alice/status/1_01.jpg", "kind": 3, "size": 10, "crc32": 1234567890 }
```

- `path/kind/size/crc32`；`size` 为原始字节数，`crc32` 为原始数据的 CRC-32——**流式媒体条目的权威校验值在这里**。

## 5. 尾标记（32 字节，属于统一流，可被整体加密）

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | magic | `XACE`（0x58414345） |
| 4 | 8 | entry_count | u64，条目总数（不含尾标记自身） |
| 12 | 8 | total_orig | u64，所有条目原始字节数之和 |
| 20 | 8 | total_stored | u64，所有条目落盘字节数之和 |
| 28 | 4 | meta_crc | u32，meta 条目的 CRC-32 |

读者逐条目累计 `seen / total_orig / total_stored / meta_crc`，读到 `XACE` 后比对：

- `entry_count != seen` → 条目数不符；
- 字节数总和不符 → 文件不完整（截断检测）；
- `meta_crc` 不符 → meta 校验失败。

三条任一失败即拒绝归档。没有尾标记（流中途结束）也会在读端表现为错误，因此**截断的归档一定读不完**。

## 6. 读取流程摘要

1. 读 80B 文件头，校验 magic / version / header_len / kdf_id。
2. 若加密：用密码 + 头参数做 KDF，比对 `key_check`（错密码在此快速失败），再实例化 XChaCha20-Poly1305。
3. `next_entry()`：从统一流读 1 字节，若为 `X` 则尝试匹配 `XACE` 尾标记（注意：普通条目 kind 不会撞上，kind=0x58=88 非法）；否则按 §3 帧头解析。
4. `read_entry_data()`：按 method 解出负载，边解边算 CRC；deflate 条目当场比对帧头 CRC 与 orig_size；store 条目帧头 crc=0 时不比（留给 index）。
5. `drain()`：读完剩余条目与尾标记，返回 index 表，供调用方统一校验流式条目 CRC。

## 7. 设计要点备忘

- **顺序流、无中央目录**：zip 需要往回 seek 写目录，SAF 的 `OutputStream` 不支持；XARC 把索引放最后顺序写，一次遍历即可。
- **头部作 AAD**：把 80B 头绑进每个密文块，头部版本/flags/KDF 参数被改立即解密失败。
- **key_check 前置**：错密码无需解完整条数据。
- **u16 密文长度前缀**：65519 上限是为了 65535 恰好可编码；这也是 `CHUNK = 64KiB − 17` 的由来。
- **分卷字段预留**：`volume_index/volume_total` 已入头，v1 固定 0/1，未启用分卷。
