# v0.4.1 Debian Web 更新（2026-10-30）

发现详情及加载提示改为在对应列表项下方展示；选择另一项时隐藏旧详情，关闭后回到原列表布局。列表行样式限制在 `.discovery-row`，避免影响详情中的做种数和来源。

Web 已部署 v0.4.1，提交 `6856cf923e5a855bb694b725aa891aacac3c9c43`，在线 dirty=false。API 保持 v0.4.0 / `97e9525`，切换前后 PID 一致，没有重启 API 或改变任务、数据、认证及采集设置。

- Web 330 项、类型检查、lint、生产构建和生产代理回归 1 项通过；没有重跑 Rust，生产 Rust 实现未改。
- 使用固定提交的本地生产构建，88 个 Web 产物逐项校验 SHA-256。Web 交付包 SHA-256 为 `4d9845805c9e06210c94ba6a77a684835e8df082f2fed8af2ab5181ea85c5027`；依赖锁仅根版本变化，Debian 复用现有 nvm/Node 依赖。
- 在 Debian 隔离候选中用两条合成记录完成真实浏览器检查：第一条详情位于第一条与第二条之间，切换第二条时旧详情消失，关闭正常；Tracker 数据仍可显示。
- 只停止并更新 Web，保留旧 dist 于 `web/dist.040-rollback`。正式 Web version、首页/发现/设置、API 代理健康、匿名任务 401 及两次服务稳定性检查通过。
- 正式密码登录限制沿用上次记录；本次没有重新尝试密码或重置认证，不称已完成正式账号登录后的页面验收。

源码/产物和脚本位于 Debian `/data/repository/user/work/rbittorrent-discovery-inline-20261030`。回执及合成数据截图见 [validation/deployment-0.4.1](validation/deployment-0.4.1/)。Git 未推送。
