# 嵌套出站组拨测就绪与复用改造（urltest / loadbalance 父组）

- 特性分支：`feat/urltest-nested-readiness`（基线 `mustang@ada6ded85`）
- 合入：`mustang`、`mustang-1.14.0`（`--no-ff` 合并，见文末跟踪信息）
- 日期：2026-09-06 / 2026-09-07
- 测试版本串：`1.14.0-Mustang.ready-test` → `ready-test6`（`96b2186dc`）

## 一、原因：为什么要改

### 1.1 现象

urltest 父组（如 `📽️ TikTok`、`🚀 节点选择`、`🌏 !cn`、`🌌 Google`）成员含 LB
子组（如 `🇸🇬 新加坡节点`）+ selector（如 `家庭宽带`、`其它地区`、`手动选择`）
时，启动/运行中出现：

- 父组把子组当时选中的**单片叶子**当成子组整体判生死，选中坏叶子即
  `TikTok ... 🇸🇬 unavailable`，而子组本体正常（误判连带）；
- 父组拨失败会 `DeleteURLTestHistory` 删掉**全局共享**的叶子 key，把子组
  自己的真数据一并销毁（互删）；
- urltest 父组 `performUpdateCheck` 存盲选首成员，导致"需要重试"条件永假，
  混合成员（组+selector）下部分有数即停，LB 子组躺等整个 interval。

### 1.2 根因链（代码事实）

1. 父组拨测把子组解析成 `Now()` 叶子直拨（`RealTag`，
   `protocol/group/selector.go`），只采样当前选中叶，不经过子组；
   LB 父组同样（`protocol/group/loadbalance.go urlTestLocked`）。
2. history 是全局共享单例（三处 `service.PtrFromContext[urltest.HistoryStorage]`
   同源，key = 叶子 tag），父子读写同一批 key，失败即互删。
3. urltest 父组有提交点（`performUpdateCheck` + `tolerance`），盲选 + 粘滞
   放大单样本误差；LB 父组无提交点（策略只看 `isAvailable` 布尔，不看延迟），
   父组测出的毫秒数对选型毫无意义。
4. 流量错误双记账：子组 `DialContext` 内部已对真叶子 `recordFailure`，
   LB 父组回来又对 `RealTag(子组)` 记一笔，同一次失败两边各 +1
  （`exclude_threshold=2` 时约等于阈值减半）。

### 1.3 为什么 LB 父组也需要改

`🐬 OneDrive` 由 urltest 改为 loadbalance，成员为
`🇭🇰/🇯🇵/🇺🇸（LB 子组）+ 🎈手动选择（selector）` 后，上述 1/2/4 在 LB
父组侧原样存在。LB 选型只关心"有数"（布尔可用），而可用性信息子组用自己的
interval 维护得更好，父组插手只带来破坏、不带来信息。

## 二、改进方向与方案

总原则：**父组对自测型子组（urltest/LB）只读状态，不测、不写、不记账**；
selector 成员保持现状（selector 自身不拨测，key 全靠别人补）。

### 2.1 urltest 父组（`protocol/group/urltest.go`）

| 提交 | 内容 |
|---|---|
| `3cfdae9` | 未就绪子组跳过：`groupMemberReady` 只看子组自身状态（urltest 子组有基于真 history 的 selection；LB 子组有叶子 history），不看父组有无其条目 |
| `720f1a0` | 被跳过时 10 秒后补测（`urlTestUnreadyRetryDelay = 10s`） |
| `85f5e3c` | 空轮重试条件修正 |
| `a461986` | 复用子组延迟：`reuseGroupDelay`（urltest 取 selection 延迟，LB 取可用叶子最小延迟，剔除熔断中的叶子），新鲜度门为父 interval |
| `e046a34` | 仅"被跳成员一次都没量到过"才重试，上限 `maxUnreadyRetries = 30`（约 5 分钟），防死子组空转；全量到过恢复正常 interval |

### 2.2 LB 父组（`protocol/group/loadbalance.go`，`96b2186d`，两刀）

1. **拨测跳过子组**（`urlTestLocked`）：成员是 urltest/LB 子组一律跳过拨测，
   有数则 `reuse` 进结果（只为面板/API 显示，**不写 history**），无数据则
   `skip untested group member`。判定复用 `protocol/group/urltest.go` 的
   `isSelfMeasuringGroup`（两边同包共用）。副作用：手动刷新也不再惊扰子组。
2. **记账跳过子组**（`DialContext`/`ListenPacket` 错误路径）：子组成员报错
   父组不再 `recordFailure`。父组整组拉黑是伪需求——子组全死时叶子 key
   自然变空，策略自动绕行 + `nextFallback` 兜底；掐长连接的权力交还子组
   自己的阈值判断（子组看到的是真叶子失败，比父组的 `Now()` 快照更准）。
3. 明确不做的：`isAvailable` 保持原样（round-robin 下抖动无感）；
   不给 LB 加提交点/快照（违背 LB 实时语义，等于重写策略）。

### 2.3 配置建议（实测结论）

- 父子组 interval 统一用默认 `3m` 即可，分开调优已无必要。
- 统一 3m 后互删只剩"启动并发几秒 + 3 分钟自愈"窗口，本改造将其连根拔掉；
  双记账走流量路径、与 interval 零相关，必须靠代码修。

## 三、效果

### 3.1 单测（`protocol/group/*_nested_test.go`，11 个）

- 复用/陈旧/未就绪/LB 最小值/剔除跳过/叶子直通/重试判定；
- 新增 LB 父组 4 个：复用 urltest 子组、跳过未就绪子组、复用 LB 子组、
  全程不写/不删共享 history（指针级断言）；
- `protocol/group` + `dns/...` 全绿，`go vet` 干净。

### 3.2 线上日志证据（ready-test5/test6，Windows）

- urltest 父组 0011–0018 清一色 `reuse`（TikTok/节点选择/!cn/Twitter/
  Facebook/Telegram/Amazon/Google），无盲测、无 `unavailable` 连带。
- `🐬 OneDrive` 启动后对三个 LB 子组**零拨测行**（旧版必有
  `outbound 🇺🇸/🇯🇵 available` 三行），仅保留 selector 成员
  `🎈 手动选择 available`（设计保留）。
- OneDrive 流量正常摊开（round-robin 到各子组叶子），`protected` 豁免标记正常。
- 子组自测失败（`pro-美国03 EOF`、`lite-香港-03 EOF`、`Biglobe x509` 等）
  本地消化，全程零 `load-balance exclude`，阈值无误触发。
- 手动刷新父组不再扰动子组数字（force 也跳子组，符合设计）。

## 四、跟踪与回退

- 特性分支：`feat/urltest-nested-readiness`（6 笔提交，`3cfdae9`…`96b2186d`）
- 合并方式：`git merge --no-ff`，分别合入 `mustang` 与 `mustang-1.14.0`，
  合并提交信息含本文件名，`git log --merges` 可查。
- 合前 tag：`mustang-pre-nested-readiness`（轻量，定在 `mustang@ada6ded85`，
  与 `mustang-pre-interrupt` 同风格）。
- 回退（三选一）：
  - `git revert -m 1 <merge-commit>`（推荐，历史可读）；
  - `git reset --hard mustang-pre-nested-readiness`（未推送下游时）；
  - 特性分支本身保留，可随时重合。
- 已知局限（有意不修）：LB 当父组时 `isAvailable` 仍看 `Now()` 叶子 key，
  子组频繁切换选择时可用性显示会抖；round-robin 语义下无实质影响，
  若未来出现 consistent-hashing/sticky 重分布异常再评估。

## 五、reF1nd-testing（1.15）基线升级 port（2026-09-08）

- 新基线：`upstream/reF1nd-testing@49228ae9c`（即 v1.15.0-alpha.2-reF1nd 构建源）。
  注意：不要跟 `testing`/`stable`（SagerNet 1.15 新架构线，已删 loadbalance
  与 DNS 组）；也不要跟 `reF1nd-stable`（1.14 旧线）。
- local `testing` 已 reset 到 `reF1nd-testing` 并 force-push。
- `mustang-1.14.0` 保持钉在旧基线（1.14 fallback），本次不动。

### port 清单（staging: rebuild/mustang-rt → mustang）

- DNS round_robin 组策略：直搬（`dns/transport/group.go`、`option/dns.go`、
  中英文檔，新旧基线三处选项文件内容一致，`git apply` 零冲突）。
- LB `exclude_threshold` 熔断 + `interrupt_exist_connections` 掐断 +
  `interrupt_exclude` 六条件豁免：port 到新 LB 结构。新基线 LB 拨测已改用
  共享 `URLTestOutbounds` + 组均值 history；熔断计数仍走业务拨号失败路径
  （`recordFailure`，跳过 `context.Canceled`），15 分钟窗口；策略 gating 由
  `AliveForTestUrl` 改为 `isAvailable`（存活且未剔除）；`RealTag` 换新签名。
- 嵌套就绪补丁（urltest skip/reuse/retry + LB 两刀 + 两个 *_nested_test.go）：
  **退役**。上游 `66beaf541`（本线已含）递归实测替代了全部需求：
  urltest 子组自己测、LB 子组成员全测、组均值 history，无盲选、无单样本、
  无互删。上游 `loadbalance_urltest_test.go`、`urltest_recursive_test.go` 覆盖。

### 验证

- `go vet` 干净；`protocol/group` 全绿（含新增 `loadbalance_health_test.go`
  4 个：阈值剔除/取消忽略/默认关闭/叶子判定）；`dns/...` 全绿
  （`dns/transport/quic` setup 失败为环境预置问题，干净基线同样失败）。
- 三平台构建（见 mustang 合并提交）。

## 六、alpha.4 基线升级

- 新基线：`upstream/reF1nd-testing@fd9b4375a`（含 alpha.3/alpha.4：provider
  parser 修复、SFA 连接列表空白修复、Android auto-redirect 完整版 + CPU
  满载修复）。
- 上游本次与补丁文件的交集仅 4 行：中断 API 改名
  `IsProviderConnectionFromContext` → `IsResourceDownloadFromContext`
  （`protocol/group/{loadbalance,urltest}.go` 各 2 行）。port 时把自有
  wrapper 的两处调用同步改名，其余 hunks 零冲突。
- 嵌套补丁保持退役。

## 七、alpha.6 基线升级

- 新基线：`upstream/reF1nd-testing@9e5ea2101`（alpha.3/alpha.4 全量：provider
  parser、多参数、SFA 连接列表、auto-redirect 完整版 + CPU 满载修复、
  tailcat 新协议）。
- 补丁文件内容级全同，仅中断 API 名沿用 alpha.4（`IsResourceDownload`），
  重放零冲突；`constant/proxy.go`、`include/registry.go` 与上游 tailcat
  钩子位不同行，mieru 钩子干净合入。

## 十一、alpha.14 基线升级

- 新基线：`upstream/reF1nd-testing@cd36ee30e`（即 `v1.15.0-alpha.14-reF1nd`
  tag 本体；上游再次重写历史，旧基线 `17397d022` 已不在上游线上，
  旧 mustang 备份 tag `mustang-pre-alpha14`）。
- 补丁 transplant：mieru / DNS round_robin 零冲突自动合并；LB **两处**
  冲突，均在 `NewLoadBalance.Start` 与健康检查函数交界处——
  (1) 上游新增 `Compatible` 兜底出站 + `collectProviderOutbounds` 改签名，
  我们的 `NewLoadBalanceGroup` 长参数调用重定位到新签名；
  (2) 上游把 `metadataNetwork` 独立成函数，恰好落在自有健康代码块头部，
  双保留（上游函数不动，自有代码整体接在其后），另删一处残留 `>>>>>>>`。
- mieru 升到 `v3.40.0`（经代理确认最新正式版）；Go 工具链升到 1.26.11
 （`go.mod` 要求 `go 1.25.5`，本地仍用最新 1.26.x；SFA 壳已用 go1.27.4，
  激进步伐不跟）。
- 基线自带问题（与补丁无关）：`experimental/boxdd` 在 Go 1.26.x 下链接
  失败，属上游预置不兼容；发布只编 `./cmd/sing-box`。
- 嵌套补丁保持退役；`mustang-1.14.0` 未动。

## 十二、alpha.15 基线升级（2026-11-29）

- 新基线：`upstream/reF1nd-testing@9a4ee7e6b`（即 `v1.15.0-alpha.15-reF1nd`；
  上游又重写了一次历史，alpha.14 的 `cd36ee30e` 已被同内容新哈希取代）。
- 内容增量（相对 `cd36ee30e`）：30 个文件、+280/−401，集中在
  `common/dialer/ebpf_self_bypass_*` 删除、`common/ktls`、`protocol/ebpf`、
  `experimental/libbox/oomprofile` 拆成 go1.26/go1.27 两份、`clients/*`
  子模块指针、`go.mod` 依赖升级（sing / sing-quic 新快照）。
- 补丁 transplant：`git rebase --onto v1.15.0-alpha.15-reF1nd cd36ee30e mustang`，
  12 个提交**零冲突**重放（上游改动面与我们的补丁集只在 `go.mod`/`go.sum`
  重叠，且为不同行）。
- 验证：`go test ./dns/...`、`go test ./transport/sudoku/...` 全绿；
  三平台构建通过；sudoku 三节点（sg/us/de）实测 `generate_204` 均 204。
- 备份：`mustang-pre-alpha15`（指向升级前 `45f34dc4a`）。

## 十三、alpha.16 基线升级（2026-12-05）

- 新基线：`upstream/reF1nd-testing@56d79ab37`（= `v1.15.0-alpha.16-reF1nd.1`；
  上游本次打了三个 alpha.16 tag，`.1` 为最新且与分支 tip 同一提交）。
- 内容增量（相对 `9a4ee7e6b`）：198 文件、+16388/−5407，主要有
  Cloudflare WARP MASQUE 客户端与 `cmd_generate_warp_masque`、连接失败探测
  （`adapter/connection_failure*`）、eBPF 自绕过重构、TLS 客户端证书、
  `sing`/`sing-quic`/`reF1nd/quic-go` 新快照。
- 补丁 transplant：`git rebase --onto v1.15.0-alpha.16-reF1nd.1 9a4ee7e6b mustang`；
  仅 mieru 两个提交在 `go.mod`/`go.sum` 冲突（上游 purego 0.10.0→0.11.3 与
  我们的 mieru v3.37.0→v3.40.0 落在同一 hunk），解决为「上游 purego 0.11.3 +
  mieru v3.40.0」；其余提交自动合并。
- 构建踩坑：首次编译时模块下载卡死（`x/sys` zip 0 字节、quic-go 停在 105KB），
  是上一条被终止的 `go build` 留下的模块缓存 `.lock`/`.tmp`。清理
  `~/go/pkg/mod/cache/download/**/*.{lock,tmp}` 后重试即恢复正常（代理本身
  测速 goproxy.cn 2MB/0.13s，不是网络问题）。
- 验证：`go test ./transport/sudoku/... ./dns/...` 全绿；三平台构建通过
  （`1.15.0-Mustang.alpha16-test`）；`sing-box check` OK；sudoku 三节点
  （sg/us/de）`generate_204` 均 204，零报错。
- 备份：`mustang-pre-alpha16`（指向升级前 `ed33b9a0d`）。

## 十四、alpha.17 基线升级（2026-12-07）

- 新基线：`upstream/reF1nd-testing@72b095a49`（= `v1.15.0-alpha.17-reF1nd`，
  分支 tip；另有 `v1.15.0-alpha.17` = `fcb5e9cd7` 为上游自己的 Bump version）。
- 内容增量（相对 `56d79ab37`）：141 文件、+18635/−4783，主要有
  MASQUE 预留 IP / 客户端请求固定隧道 IP、endpoint 冷启动懒加载、
  `sing-box generate warp-wireguard`、wireguard endpoint 重构，
  以及 `sing`/`sing-tun`/`sing-quic`/`fswatch` 新快照。
- 补丁 transplant：`git rebase --onto v1.15.0-alpha.17-reF1nd 56d79ab37 mustang`，
  14 个提交**零冲突**（`go.mod`/`go.sum` 虽在重叠文件列表里，但本轮上游没动
  mieru/purego 相关行，自动合并成功）。
- 构建踩坑：新快照模块在 goproxy.cn 上反复僵死（`sing`/`sing-tun`/`sing-quic`
  的 zip 卡 0 字节，curl 30s 无响应）。处置顺序：
  (1) `pkill -9 -x go` + 删 `~/go/pkg/mod/cache/download/**/*.{lock,tmp}`；
  (2) 用 `GOPROXY=direct GOSUMDB=off` 预下载（注意 `replace` 后的模块名是
  `github.com/sagernet/sing` 等，不是 `github.com/reF1nd/sing`，后者会报
  "not a known dependency"）；
  (3) 编译/打包用 `GOPROXY=off` 复用缓存。
- 验证：`go test ./transport/sudoku/... ./dns/...` 全绿；三平台构建通过
  （`1.15.0-Mustang.alpha17-test`）；`sing-box check` OK；sudoku 三节点
  （sg/us/de）`generate_204` 均 204，零报错。
- 备份：`mustang-pre-alpha17`（指向升级前 `07f2e2902`）。

## 十五、alpha.18 基线升级（2026-12-11）

- 新基线：`upstream/reF1nd-testing@3db891767`（= `v1.15.0-alpha.18-reF1nd`，分支 tip）。
- 内容增量（相对 `72b095a49`）：128 文件、+9221/−1830，主要是
  wireguard on-demand endpoint 的挂起/租约逻辑、MASQUE 预留 IP 相关调整，
  以及 `sing-quic` / `sing-usbip` / `sing-tun` 新快照。
- 补丁 transplant：`git rebase --onto v1.15.0-alpha.18-reF1nd 72b095a49 mustang`，
  15 个提交**零冲突**。
- 额外协议版本核查（本次新增的检查项）：
  - **mieru**：上游最新即 `v3.40.0`（2026-11-23），当前已是该版本，无需更新。
  - **sudoku**：与 Mihomo `Meta` 分支当前源码逐文件比对，wire 层无变化
    （`kip.go` / `session_keys.go` / `crypto/record_conn.go` / `obfs/sudoku/*` /
    `ws_auth.go` / early-data 常量 `ed`+`X-Sudoku-Early` / `applyWSHeaders` 全部一致）；
    剩余差异仅为我们不移植的服务端握手、`multiplex/`、`replay.go` 及
    `common/pool` 相关改写。**不需要同步**。
- 构建踩坑：`GOPROXY=off` 下缺 `sing-quic`/`sing-usbip` 新快照导致测试与打包失败；
  用 `GOPROXY=direct GOSUMDB=off go mod download github.com/sagernet/sing-quic
  github.com/sagernet/sing-usbip`（注意是 `replace` 后的规范模块名）补齐后恢复。
- 验证：`go test ./transport/sudoku/... ./dns/...` 全绿；三平台构建通过
  （`1.15.0-Mustang.alpha18-test`）；`sing-box check` OK；sudoku 三节点
  （sg/us/de）`generate_204` 均 204，零报错。
- 备份：`mustang-pre-alpha18`（指向升级前 `ebc1a4dec`）。
