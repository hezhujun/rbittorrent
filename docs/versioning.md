# 版本与部署身份

发布工具要求 Python 3.11 或更新版本。`VERSION` 是项目版本的权威来源。Rust CLI、API 和 Web 同步使用稳定的 `MAJOR.MINOR.PATCH`，首个统一部署版本为 `0.2.0`。`Cargo.toml`、`Cargo.lock`、`web/package.json`、`web/package-lock.json` 必须同步，`CHANGELOG.md` 记录用户可见变化。

## 查询已运行的版本

```sh
/path/to/rbittorrent --version
/path/to/rbittorrent-service --version-json
curl -fsS http://127.0.0.1:3000/api/v1/version
curl -fsS http://127.0.0.1:5173/version.json
```

后两项分别查询 API 与 Web 自身，不能用其中一个替代另一个。版本查询响应为 `version`、完整 `commit`、`dirty` 三字段。Git 开发构建的 `dirty: true` 表示存在未提交输入；无法确定来源时返回 `null`，不得当作正式发布。身份在构建时冻结，运行时不读取服务器当前 Git 或环境变量。原 `/api/v1/health` 响应保持不变。版本信息不含路径、认证信息或运行配置。

## 发布新版本

1. 缺陷修复增加 PATCH；新增兼容功能增加 MINOR；不兼容变更增加 MAJOR。0.x 阶段在变更记录中明确任何不兼容行为。
2. 修改上述五个版本文件，添加 `CHANGELOG.md` 版本条目，完成对应测试并提交。
3. 检查版本一致性并创建不可移动的带注释标签。以下以本次版本为例：

```sh
python3 tools/release.py check
git tag -a v0.2.0 -m 'rbittorrent 0.2.0'
python3 tools/release.py check --release
python3 tools/release.py archive 0.2.0 /tmp/rbittorrent-0.2.0.tar.gz
```

标签必须指向已提交、验收过的源码；发布后不覆盖、删除重建同名标签，修正内容使用新版本。提交和标签推送按单独授权执行。`archive` 始终从标签导出，不包含当前目录的未提交内容或未跟踪文件，并拒绝覆盖现有产物。

归档身份记录的是导出时的源码，不会自动检测解压后的手工修改；需要修改代码时，应回到 Git 创建新版本再导出。

生成的 tar.gz 带 `.release.json`，旁边的 `.tar.gz.json` 保存版本、标签、提交和归档 SHA-256。远端应核对 SHA-256，解压到独立源码目录，在目标 Linux 架构构建；不要把新源码覆盖旧 Git checkout，否则构建会优先使用那个 checkout 的 Git 身份。

```sh
# 在解压后的源码根目录
cargo build --release --locked --bin rbittorrent-service
cd web
npm ci
npm run build
```

API 和 Web 可分别部署，但应记录各自版本、commit、产物校验和及回滚路径。部署后分别查询两个版本入口，核对 `dirty: false` 和预期 commit。版本号表示源码发布内容；二进制/静态产物的实际字节仍用 SHA-256 确认，配置和数据不由版本号表示。Oracle 1 核 1 GB 上无需运行持续性能探针；版本查询不启动下载或恢复扫描。

## 比较部署内容

```sh
python3 tools/release.py compare 0.2.0 0.2.1
git diff v0.2.0 v0.2.1 -- src web tools
git log --oneline v0.2.0..v0.2.1
```

比较命令要求两个版本标签已存在且各自清单一致；上面的 `0.2.1` 是未来版本示例。现有 `v0.1.0-learning-complete` 是历史学习标签，保留不变，可用普通 `git diff` 与新标签比较。

旧 Debian/Oracle 部署没有这些查询入口，不能据仓库的新版本号认定它们已升级；首次采用此流程部署后再记录在线版本。本次添加版本管理不包含远端部署。

## 本次验收

Rust 相关测试 153 通过、1 忽略，全目标编译和严格 Clippy 通过；Web 318 项测试、类型检查、lint、生产构建及生产模式测试通过；发布工具 7 项临时 Git 仓库测试通过。覆盖干净/未提交/未知来源、归档无 Git、父仓库隔离、运行时环境不可覆盖、标签移动、重复身份文件与版本不一致拒绝。未重跑下载协议全套测试，未执行远端部署。
