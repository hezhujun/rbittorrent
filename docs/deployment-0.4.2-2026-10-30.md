# v0.4.2 Debian Web 更新（2026-10-30）

发现首页列表和发现状态的自动读取、失败重试间隔从 5 秒改为 30 秒，计时从上一轮请求完成后开始，不叠加请求。首次加载及手动点击搜索仍立即执行；提交的搜索结果与非首页仍不自动轮询。未调整其他页面或共享启动恢复状态的轮询。

Web 部署 v0.4.2，提交 `9d5a6243cac9f6b0f3e92440337a465356bf32ed`，dirty=false；API 保持 v0.4.0，进程未重启，任务、数据、认证和采集设置未改。

- 调整现有虚拟时钟回归，确认请求未完成不叠加，完成后 29999 ms 内不重发，30000 ms 时才启动下一轮。
- Web 330 项、类型检查、lint、生产构建和生产代理回归 1 项通过；未重跑 Rust，生产 Rust 实现未改。
- 固定提交的本地生产构建包含 88 个文件；Web 包 SHA-256 为 `0b0878afa1abb6d19b5913c6fc5c047632a56b5cce3a11320fb821890446dea8`，候选启动与逐项产物校验通过。
- 仅更新 Debian Web，在线版本、首页/发现/设置、代理健康、匿名任务 401、API PID 不变及两次 Web 稳定性检查通过。正式密码限制沿用前次记录，本次没有重新登录正式账号。

产物、源码及脚本位于 Debian `/data/repository/user/work/rbittorrent-discovery-refresh-20261030`，旧 Web 保留在 `web/dist.041-rollback`。回执见 [validation/deployment-0.4.2](validation/deployment-0.4.2/)。Git 未推送。
