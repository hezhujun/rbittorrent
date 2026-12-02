# Discovery 添加下载不刷新列表（Debian Web 快速部署，2026-12-03）

用户要求直接覆盖服务，经确认目标是 Debian Web（Oracle 只跑 Rust API、复用 Debian Web）。本轮只改 Web 前端，Rust API 无改动、未动 Oracle。

## 变更

发现列表的「添加下载」之前复用公共 `mutate()`，成功后无条件 `setReload(+1)`，导致发现列表清空重拉（表现为刷新）。改为给 `mutate` 增加 `reloadAfter` 参数，下载动作传 `false`，成功后只显示 “Added … to downloads” 提示，不再重拉列表。

- 提交 `9e91cc2e4a6122e02f1144e18f6793b185a44ee8` `fix(web): add discovery download without reloading the list`，仅改 `web/app/components/discovery-panel.tsx`。
- 未修改版本号：沿用 `VERSION 0.4.6`，属于 v0.4.6 之上的快速 Web 部署，非新 tag 发布。Web 在线身份由提交哈希区分（9e91cc2 vs 0.4.6 的 a7c5ab5）。

## 本地验证

- `npm run typecheck`、`npm run lint`、`npm test`（331 项）、`npm run build`、`npm run test:production`（1 项）全部通过。
- 构建产物 `web/dist` 共 88 文件，冻结身份 `version:0.4.6 / commit:9e91cc2 / dirty:false`。

## 现场与边界

- 目标 Debian `debian.invalid`（192.0.2.214），user systemd `rbittorrent-web.service`，WorkingDirectory `/home/user/.local/opt/rbittorrent/web`，端口 5173。
- 只替换 `web/dist`（88 文件）。部署后 manifest SHA-256 `d44ab6d66547864b349041e36758160e28d4850170d2051da9631141099a6825`。
- 传输 tar 因 macOS 附加了 AppleDouble `._*`（105 个），解压后已删除，正式文件为 88 个、无残留。
- 回滚副本 `/home/user/.local/opt/rbittorrent/web/dist.rollback-20261203-003752`（含旧 v0.4.4 构建），验证通过后已按用户要求删除；临时 tar 包（本机与 Debian 的 `/tmp/rbittorrent-web-dist-9e91cc2.tar.gz`）一并清理。
- 保留：`~/.config/rbittorrent/web-backends.json`（Oracle 后台）、drop-in `30-backend-store.conf`、`node_modules` 符号链接与 systemd unit。API（`rbittorrent.service`）PID 785 未变，仍 v0.4.4 / 19f310f / dirty=false。

## 结果

- Web 在线 `0.4.6 / 9e91cc2e4a6122e02f1144e18f6793b185a44ee8 / dirty=false`，`NRestarts=0`。
- 页面 `/`、`/discovery`、`/settings` 均 200；代理 health 200；匿名 `/api/v1/torrents` 401。
- 新 discovery-panel chunk（`DRiFrC_S`）200、旧 0.4.4 chunk（`P_ODkIDj`）404。
- 两轮相隔 10 秒稳定性检查通过；后台目录保留 2 项（Local service + Oracle）。

未完成正式登录后的浏览器点击验收；未推送 Git。
