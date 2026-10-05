# Web 独立部署与后台切换

从 `0.2.0` 起，部署使用固定 `vMAJOR.MINOR.PATCH` 标签导出的源码包，记录归档/产物 SHA-256；部署后分别核对 API `/api/v1/version` 和 Web `/version.json` 的版本、commit 与 `dirty: false`。版本打包、比较及旧部署迁移见[版本管理](versioning.md)。

Web 是独立 Node 服务，可部署在与 Rust API 不同的主机。浏览器只访问 Web 的同源 `/api`；Web 代理转发到管理员配置的后台，无需开启 API CORS。本功能不是纯静态站点导出。

可在页面展开 Add backend service，填写名称、API origin 和默认后台管理密码，保存后在下拉框切换。服务记录写入 Web 服务器磁盘，Web/系统重启后自动读取。目标地址应填写 API 地址，不是 Web 页面地址；新后台切换后单独登录。

也可在启动 Web 时设置运行期环境变量（修改后重启 Web，无需重新构建）：

```sh
cd web
npm ci
npm run build
RBITTORRENT_BACKENDS='[{"name":"Debian","url":"http://192.0.2.214:3000"},{"name":"Remote","url":"https://api.example.com"}]' npm run start -- --hostname 0.0.0.0 --port 5173
```

systemd 部署将同一 `RBITTORRENT_BACKENDS` JSON 写入 Web 单元的 EnvironmentFile，并确保该变量传入启动进程。开发 `npm run dev` 使用相同代理实现和配置。未设置时默认连接 `http://127.0.0.1:3000`。

后台 URL 必须是 HTTP(S) origin，不能带路径、账号密码、query 或 fragment；最多 32 项，不允许重复。地址必须从 **Web 服务器** 可达。后台继续保持 loopback 时，可用 SSH 隧道或受控反向代理连接；直接监听非 loopback 使用现有 `--listen IP:port` 并配置认证，网络访问限制为 Web 主机。跨公网连接使用 HTTPS 或加密隧道。Web 主机独立部署时，移除 Web systemd 单元中对本机 API 的 Requires/After 依赖。

每页顶部的 Backend service 下拉框在登录前也可使用。选择后整页重新加载，丢弃旧后台的界面和轮询状态；已发送操作仍可能在原后台完成，切换不会取消下载。选择持久保存在 localStorage，关闭浏览器或重启后仍恢复；旧 sessionStorage 记录首次加载时迁移。其他已打开页面仍使用加载时的后台，不会被另一页切换悄悄改写；新页面或刷新后使用最近保存的选择。每个后台单独登录；登录令牌也持久保存在 localStorage，但仍遵守 24 小时有效期和后台失效规则，不保存密码原文。令牌按规范化地址 SHA-256 隔离，改名称/调整顺序不影响身份，改地址不会沿用旧令牌。此前无后台身份的旧登录需要重新登录。

代理只接受环境配置及已授权保存的后台 ID，不接受请求头中的任意 URL；目录只返回名称和 ID。未知 ID 返回 400，配置无效返回 503，不静默切到其他后台。保留 Bearer 认证、4 MiB 请求上限、30 秒上游超时和禁止缓存；不向后台转发浏览器 Cookie，也不向浏览器转发 Set-Cookie，避免不同后台同名 Cookie 串用。Web 页面与代理应部署在受控访问范围内，尤其是配置无认证的 loopback 后台时。

验证：`npm run lint`、`npm run typecheck`、`npm test`、`npm run build`、`npm run test:production`。生产测试使用两个独立 HTTP fixture 后台，验证目录、选择路由、Bearer/Cookie 隔离、未知后台、401、上传和超限拒绝。真实远端部署与浏览器点击验收需单独记录。

2026-09-23 本地结果：19 个测试文件共 129 tests 通过，lint/typecheck/build 与 git diff --check 通过。生产双后台集成测试首次因沙箱监听 127.0.0.1:3000 返回 EPERM，授权环境重跑通过。未修改 Rust API，未进行远端部署或浏览器实际点击验收。

## Debian 部署验收（2026-09-23）

已部署本步含持久化选择的 Web 构建到 `user@192.0.2.214`，访问地址 `http://192.0.2.214:5173`。保留 nvm Node 26.3.1 与现有 systemd 配置，仅重启 Web；Rust API PID 774 前后不变。当前未配置额外后台，继续使用默认本机 `127.0.0.1:3000`。

- 回滚备份：`/home/user/.local/opt/rbittorrent/backup-web-backends-gm5fqp4u`，包含旧 app、dist、scripts、vite.config.ts 和 Web unit 副本。回滚时停止 Web，恢复前四项后启动 Web；本次未修改 unit。
- 上传包 SHA-256：`db79c8f5fe8290f02d2d56909eced48ed44cfb6bf127b37d709e6a36300a61dc`；远端安装前已核对。
- 最终构建与生产双后台集成测试通过；此前 lint/typecheck 与 130 项 Web 测试通过。
- 线上三个页面 HTTP 200；后台目录及选中后台 health 200；认证 enabled；未认证 torrents 401；未知后台 400；Web active。
- 实际浏览器访问已确认登录前 Backend service 选择框，当前 Local service。线上仅一个后台，未进行真实远端双后台切换或操作系统重启验收；重启后的选择/令牌恢复由定向回归验证。


## 页面新增服务的持久化与认证

记录默认保存于 Web 工作目录 `.rbittorrent-web/backends.json`，可用 `RBITTORRENT_BACKENDS_FILE` 指定固定绝对路径。部署必须保留这个文件；建议将其置于版本目录之外。新目录 0700、文件 0600，串行写入、临时文件同步后原子替换并同步目录。损坏记录报错，不覆盖；相同规范化 URL 不重复新增。当前支持单个 Web Node 进程写入，不支持多个 Web 副本共享文件并发写。

管理员由环境配置的第一个后台（未配置时为本机 3000）认证；新增前必须使用该后台有效 Bearer，且其认证必须开启。页面管理密码仅用于该后台正常登录，不写入服务目录。默认后台离线时仍能切换已保存服务，但不能新增。登录会更新默认后台会话，遵守后端原有单会话语义。普通访客不能借新增入口配置代理目的地。服务目录最多 32 项，名称最多 80 字符；POST 拒绝跨来源及非 JSON，正文最多 4 KiB。

## 页面新增与 Debian 前后端更新（2026-09-23）

已将页面新增后台及磁盘目录支持部署 Debian。Web systemd drop-in `30-backend-store.conf` 将存储固定为 `/home/user/.config/rbittorrent/web-backends.json`，首次成功保存时创建；更新构建目录不覆盖此文件。默认后台仍为本机 API，新增操作需其当前密码，不能使用其他后台密码授权目录写入。

验证：135 Web tests、lint/typecheck/build 通过；生产双后台代理、认证新增、匿名拒绝、文件落盘及真实 Web 进程重启后目录保留通过。线上三个页面、目录、health、auth status、受保护 API 401 正常，页面 HTML 包含 Add backend service。没有在生产目录中添加虚构后台；此次未进行浏览器表单提交验收。

同时部署后端提交 `1567e31`，Debian release 二进制 SHA-256 `9c3a8bac827cf03d11815824aaa78ffb6b057b5dd562488ebaf7d85d3cb4a716`。本地与远端全部 Rust 源码/Cargo 清单指纹一致；Debian 原生 6 项 service_restart_recovery_test 与 80 项 task_manager 回归通过。测试命令首次误用了不带 `_test` 的目标名，修正后通过。

完整备份：`/home/user/.local/opt/rbittorrent/backup-backend-register-recovery-jss2tvaz`，包含旧二进制、Web 文件和停机后的 `.rbittorrent` 状态。旧服务正常停机约 7.445 秒，退出码 0。新 API PID 27594；启动日志恢复五个任务并自动选择四个非用户暂停任务，未出现 restart_interrupted 返回错误；任务 ID、已验证进度、认证文件和 cc50d0… 手动暂停标记保持。前后端健康检查通过。

未重启整个 Debian 系统；实际服务冷启动加原生正常停机/SIGKILL 回归验证自动恢复。现有环境密码与当前持久化认证不一致，使用原环境凭据做只读 API 清单请求返回 401，未改密码；生产任务核对使用磁盘清单、检查点及启动日志，未声称完成登录后的 API 列表验收。后端原有会话仅在内存，API 重启后需要用当前密码重新登录，浏览器保存旧 token 不代表服务仍接受它。

## 后台不可达提示修复（2026-09-23）

认证检查失败原先错误地将 AuthGate 设为 open。改为首次失败显示明确连接失败卡片，保留外层后台切换/新增入口与手动重试。认证探测最多八秒，每轮结束五秒后再查；卸载与重试取消旧探测。运行中断连隐藏但不卸载已打开工作区，保留组件状态，提示缓存数据可能过期及已发送操作可能仍完成；恢复后显示原工作区。断连不清除登录令牌，401 保持正常重新登录逻辑。设置页去掉固定 localhost 错误描述，默认后台管理登录也区分密码错误与连接失败。服务目录加载失败不再同时永久显示 Checking access，提供重载按钮。

138 Web tests、lint/typecheck/build、生产代理集成通过；新增真实 fixture 后台关闭后 auth/status 返回 502 的检查，状态机覆盖首次失败不放行、恢复认证分支及运行中保留状态。未进行浏览器点击验收。

修复已部署 Debian Web，备份 `/home/user/.local/opt/rbittorrent/backup-web-offline-qj6e6xrn`；部署保持后端目录文件和 API PID 不变，仅重启 Web，页面与目录响应正常。
