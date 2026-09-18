# Web 首次访问与生产启动

`AuthGate` 初始显示 Checking access，等待客户端脚本加载、React hydration 和 auth/status 请求。Debian 旧 Web 使用 NODE_ENV=development 与 vinext dev；API 本机测量约 0.5 ms，开发代理约 1.8 ms，认证接口本身不是该次测量的瓶颈。浏览器探测工具超时，未取得浏览器完整 waterfall，不将 HTTP 响应时间视为完整首次交互耗时。

原生产构建没有 API 代理，auth/status 返回 404。尝试框架 rewrites 时 GET 正常，但本地真实生产测试的 POST 401 被转换为 502（Node fetch 报 expected non-null body source）。最终以 app/api/[...path]/route.ts 提供固定 loopback 转发，保留路径/query、认证头、Cookie、HTTP 方法和响应码；请求体最多 4 MiB，与服务上传上限一致，有限缓冲避免不可重放流导致的 POST 401 错误；移除逐跳头以及自动解压后失效的编码/长度头，API 响应 no-store。现有开发代理仍保持原行为。

验证：126 Web tests、lint/typecheck/build 通过；`npm run test:production` 使用本地 mock API 和真实生产服务器，验证编译页面、GET query/Authorization/Set-Cookie、POST 401 和 JSON body、上传及超限 413。测试需要端口 3000、5188 空闲，先执行 npm run build。

Debian 先在 loopback 5188 验证产物，随后只更新 Web app、dist、package.json 和 systemd Web 单元，保留 nvm 26.3.1、原监听 5173，改为 NODE_ENV=production 与 npm run start。Rust API 无变更且 PID 585391 未变；Web PID 591879，双方 active、NRestarts=0。隔离预览已停止。

LAN 单次页面请求由切换前约 209 ms 到切换后约 50 ms，生产 auth/status 约 17 ms；并非同样冷缓存条件的基准测试。HTML 已确认使用 /_next/static/chunks 编译脚本，无开发入口。未更改密码、会话校验或绕过 Check access；完整浏览器首次可交互耗时仍待复测。

回滚材料：`/home/user/.local/opt/rbittorrent/backup-web-production-4jcw50_g`。后续部署必须构建并同步 dist，再重启 Web；仅替换源文件不会更新生产页面。
