# Discovery 提交搜索后仍显示旧列表（2026-09-26）

## 证据

用户确认点击“搜索”或按回车后内容不变，不是仅输入未提交。Oracle 只读检查中，认证成功后的空列表查询在 40 秒截止仍未返回；未执行后续预定搜索，避免继续堆积查询。生产 `EXPLAIN QUERY PLAN` 显示 count/list 均使用 `work(status,next_retry_at)`，列表还需 `TEMP B-TREE FOR ORDER BY`。此索引为采集调度设计，不能覆盖名称/hash 过滤和 last_seen 排序，回表访问会涉及含大 metadata/files 的记录。

Web 单请求 12 秒超时，旧实现每次结束 5 秒后再次查询；搜索失败仍留着上一份 snapshot，且将具体错误统一显示为离线。搜索还与 collector options 通过 Promise.allSettled 绑定：任一失败都丢弃整份新结果。慢查询、重试和保留旧列表共同产生“内容不断刷新但不是搜索结果”的现象。没有据此宣称所有 `database is locked` 已找到根因。

## 修改

- `DiscoveryStore::open` 在旧字段迁移之后自动创建仅 ready 条目的 `discovery_ready_search(status,last_seen DESC,id ASC,name,v1_hash,v2_hash)` 部分索引。
- count 和列表显式使用此索引；过滤与排序在紧凑索引完成，输出明细只需读取选中的行。保持名称/hash 子串匹配、ready 限制、排序和分页。修复开发阶段没有直接修改生产 schema 或删除记录；部署后由服务启动自动创建索引。
- 保留点击搜索/回车提交；每次提交都会重新请求，即使关键词不变。请求身份包含 query、offset 和刷新序号，新搜索不显示旧结果。
- 取消旧请求、清理定时器并忽略迟到结果，取消信号与 12 秒超时组合。非空搜索及后续分页不自动重刷；无过滤第一页保留五秒轮询。
- 搜索错误、加载、零匹配分别显示；搜索失败不无限自动重试，用户可再次搜索。设置请求与搜索分开，设置失败不丢弃结果。搜索时采集状态是同次查询快照，也不自动更新，手动搜索可刷新。

## 验证

- Rust 定向覆盖索引执行计划、无全量临时排序、ready 过滤、名称大小写、hash、分页、零匹配及缺少索引的旧库重开迁移。
- 本地合成 2000 条、每条 64 KiB raw_info + 8 KiB files、1 MiB SQLite cache 的相同查询：旧路径 0.0644 秒，覆盖索引 0.0017 秒，结果数量及首项一致。仅代表该合成场景，不等于 Oracle 上线耗时承诺。
- Web 156 tests、typecheck、lint、build 通过；新测试覆盖搜索不重刷、旧请求取消、迟到响应隔离、失败不循环、默认列表串行轮询和双 API 请求取消。
- 本地生产 Web + 合成后台，浏览器验证点击搜索匹配项、回车零匹配、失败明确提示、设置接口 503 时搜索仍成功；请求日志确认搜索与失败均未继续定时请求。
- 首次完整 Rust 回归在 BEP27 下载完成公告等待十秒处超时（文件已 100%）；独立复跑 0.70 秒通过，最终全量 1720 passed / 9 ignored、严格 Clippy 通过。没有修改无关协议代码或该测试。

修复提交 `89b5734`。用户授权部署，首次启动建索引预留时间并备份旧版本及状态。


## 部署（2026-09-26）

源码归档 SHA-256 `6bba9d5e501a87f4697ea1523a54708c9bce38f0d24b20b38f589ab268763437`，Web 归档 `7992934e753bbd5d06e40bbfbe08c1a9b537c218e0b626a290a8db098ae580b5`。Debian 原生离线 release 构建、Oracle glibc 2.31/OpenSSL 1.1 兼容构建。两台先运行隔离旧结构数据库：自动迁移、空列表、名称、hash、无匹配查询均通过。

### Debian

- release SHA-256 `9d316a3688ca76daf0e2484be167b2a39800ea086773f360467f5a2b8943becf`，PID `1523433`。
- 后端备份 `/home/user/.local/opt/rbittorrent/backup-discovery-search-dmjit9wc`，Web 备份 `/home/user/.local/opt/rbittorrent/backup-search-web-0c0xk0s9`。
- 部署前实际 1 个任务，正常停机 0.032 秒，任务/进度/手动暂停/认证保留，API/Web active；Web 代理 health 200、匿名 discovery 401。
- 生产库 2484 条 ready，覆盖索引执行计划通过；本机数据库空查询 0.0015 秒、linux 0.005 秒（2 项）、无匹配 0.0046 秒（0 项）。这是只读 SQL 测量，不是登录后浏览器端到端耗时。
- Debian 当前密码与旧初始化环境值不同，未更改认证；登录后页面沿用本地生产构建的浏览器验收，未冒充远端登录验收。

### Oracle

- release SHA-256 `15c4a061e8ccfa50161478d9dd2196cae956b427789e7b9699a28507c9d975ee`。
- 备份 `/var/backups/rbittorrent-discovery-search-562395vv`，部署前实际 4 个任务。
- 新 PID `700508`，active、NRestarts=0，本机 health 200。
- 首轮认证后 HTTP API 实测：空查询 0.638 秒（14,325 条、返回 50 条），已有完整 hash 0.584 秒（准确 1 条），无匹配 0.590 秒（0 条）。这是部署时本机 HTTP 采样，不是所有未来请求的保证；修复前同入口空查询 40 秒超时。
- 生产覆盖索引/无临时排序计划验证通过；并行完整数据核对期间只读 SQL 空列表 0.9826 秒、linux 0.2069 秒（16 项）、无匹配 0.6157 秒。
- 最终部署校验通过：正常停机 5.245 秒，4 个任务/进度/手动暂停/认证保持，原 14,323 条 ready 元数据逐条哈希全部保留，核验时 14,325 条。随后生产 HTTP 空查询 0.225 秒（14,327 条）、准确 hash 0.089 秒（1 条）、无匹配 0.109 秒（0 条）；对应 SQL 空查询 0.0088 秒、linux 0.1789 秒、无匹配 0.1202 秒。旧版本和状态备份保留，未回滚。

## 加载反馈优化（a3515cb，已部署）

搜索按钮增加旋转图标与“正在搜索…”，结果区显示醒目的加载卡片及等待说明。按当前请求身份判断 loading；同一查询等待期间按钮禁用且回车不重复发起请求，修改关键词可替换查询。成功、无匹配及请求失败均结束 loading；仅结果返回后显示固定结果说明。中英文、状态播报及减少动态效果偏好均支持，不显示虚构百分比。

Web 156 tests、lint/typecheck/build 通过。本地生产构建配合 2.5 秒延迟目录接口，浏览器验证点击与回车立即显示加载卡片和禁用按钮；返回无匹配后恢复按钮，503 显示失败并结束 loading。截图检查加载图标与等待文本可见。

### Loading 部署验收

用户授权提交部署，a3515cb 部署至 Debian Web，归档 SHA-256 为 99caf9a90010e940b31485fb6efb3818093516cadbfb083558c167d5ee4af3dc。备份 /home/user/.local/opt/rbittorrent/backup-loading-web-ir0u8dfs 保留，失败自动恢复 app/dist。部署后 API/Web active，discovery 页面与代理 health 为 200，匿名 discovery 为 401，远端构建包含 discovery-loading；后端 PID 1523433 与部署前一致。Oracle 使用同一 Web，无需替换后端。交互验收沿用本地生产浏览器结果，未重新完成远端认证点击验收。
