# 发现详情的 Tracker 做种数

发现详情打开后独立请求 `GET /api/v1/discovery/{id}/tracker-stats`，文件列表不等待网络统计。页面显示做种数、同一来源的下载中 peer 数、脱敏 Tracker 来源及查询时间；允许手动重新查询。关闭详情或切换记录时取消浏览器请求，迟到响应不会更新已关闭的视图。

## 统计口径

- 只使用设置中的公共 Tracker，对已验证为公开的元数据执行 HTTP/HTTPS 或 UDP scrape，不发送 announce、不登记下载 peer。WebSocket Tracker 暂不支持。
- HTTP 将最后一个路径段的 `announce` 前缀换为 `scrape`，保留后缀及已有查询参数；不自动跟随重定向，响应上限 256 KiB，按原始二进制 info-hash 精确匹配统计。
- UDP 使用 BEP 15 connect + scrape，同一 socket、事务 ID 和响应来源校验；不支持携带凭据或特殊路径的 UDP URL，不静默忽略其鉴权参数。当前只尝试 DNS 返回的第一个地址，不进行重试。
- v1/hybrid 使用 v1 hash，纯 v2 使用 SHA-256 前 20 字节；详情的已验证别名解析为同一个目录身份。
- 多 Tracker 取已收到结果中的最高做种数，来源与下载中 peer 数取自同一个响应，不相加。不表示全网实时总数，也不保证 peer 可连接。未返回 `complete`、不支持 scrape、拒绝、超时或格式错误均为未知；有效的 0 与未知分开。
- 未验证元数据、私有种子或关闭“公共 Tracker”来源时，不进行公共查询。停止采集不删除目录；公共 Tracker 来源仍启用时可以按需查看统计。

## 预算与缓存

每次最多查询配置中前 16 个去重后支持协议的 Tracker，4 路并发，每端点 3 秒，整轮约 6 秒；同一进程最多同时处理 2 轮。成功缓存 5 分钟，失败缓存 1 分钟；缓存键包括目录身份及所选 Tracker 配置，同键并发请求共用结果。网络开始前先登记失败冷却，取消请求也不会立即发起重复查询。

缓存仅在内存中，最多 256 项；有效缓存占满或查询额度不足时返回 busy，不无界排队。重启清空缓存，重新查询按钮仍遵守缓存时间。列表及发现数据库没有新增统计字段或迁移，DHT scrape 尚未实现。

响应字段为 `seeders`、`leechers`、`source`、`checkedAt`、`retryAt`、`status`。无法查询的数量为 null；时间采用 Unix 秒。status 包含 `ok`、`unknown`、`disabled`、`private`、`metadata_unavailable`、`no_trackers`、`busy`。接口沿用正式认证中间件；来源只显示 scheme、host 和 port，不显示用户名、密码、路径或查询参数。

## 验证

新增协议测试覆盖 HTTP 二进制 hash、真实 0、缺失/无效计数、响应体上限，以及 UDP 同端口 connect/scrape、事务匹配和迟到响应；服务测试覆盖缓存合流/过期、最大值与来源配对、失败冷却、取消、并发额度、总时限、来源开关、元数据边界及 v2 别名；Web 覆盖响应校验、取消以及 0/未知的渲染。

本地首次协议网络测试被沙箱拒绝绑定端口，允许回环网络后原样复验通过。服务测试修正了 SHA-1/SHA-256 不同 digest 版本的测试 trait 导入，并将总时限测试调整为容纳 Tokio 定时器的 1 ms 精度；未放宽生产查询期限。Clippy 发现的两处测试读取计数未处理已修正。

v0.4.0 发布前完整 Rust 2087 通过 / 10 忽略，全目标严格 Clippy、6 个改动 Rust 文件格式及 diff 检查通过；Web 330 项、生产模式回归 1 项、类型检查、lint 和生产构建通过。Mac 测试链接器保留既有大 unwind section 警告，Rust 测试成功；Linux 构建与部署结果另记。
