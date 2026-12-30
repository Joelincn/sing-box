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

## 十六、入口级自动故障切换（entry_failover，2026-12-11）

### 背景

线路的节点分属两个入口族，但每个节点域名只解析出**一个**入口 IP；入口本身会整段不可用
（实测 `194.77.76.17` 曾连续 2~3 分钟全部超时，同期另一入口正常）。同一节点从两个入口
接入时**出口 IP 完全相同**，因此可以在入口层做切换而不破坏「固定出口」约束。

### 实现（两个补丁，同一开关）

| 补丁 | 位置 | 作用 |
|---|---|---|
| A 同族竞速 | `common/dialer/race.go` + `resolve.go` | 多地址时分段启动（默认 500ms），先通者胜，其余取消并关闭 |
| B 入口池学习 | `common/entryfailover/` | 从配置里已有节点域名的解析结果自动归纳共享入口，无需任何地址列表 |

自动判定规则（只读配置，不访问外部服务）：

1. 同一末级域（如 `digitaldashcloud.com`）内，某 IP 被 **≥2 个节点域名共用**；
2. 该域唯一 IP 数 **≤8**（观察窗口内允许入口轮换）。

实测分类：ddc 112 个节点域名 → 2 个共用入口（命中）；mieru 15 域名 13 IP（自动排除）；
ss01 单域名直接返回 2 个 A 记录（走 A 竞速，不需要池）。

池的刷新：启动时解析全部节点服务器域名（去重），之后每 `refresh_interval`（默认 10 分钟）
重解析；超过 3 个周期未再出现的地址自动淘汰。服务商换入口 IP 时，节点域名本身会返回新 IP，
池随之更新；候选顺序按「最近一次观察时间」倒序，轮换后旧地址最多浪费一次错峰尝试。

### 配置

```json
"route": {
  "entry_failover": {
    "enabled": true,
    "fallback_delay": "500ms",
    "refresh_interval": "10m"
  }
}
```

默认关闭。关闭时 `enabled=false`，拨号仍走原来的 `DialParallel`/`DialSerial`，行为与上游一致。

### 行为边界

- 只在「出站连接节点服务器地址」这一层生效；用户目标域名、协议、TLS/SNI、UUID、`server_port`、
  ws Host、DNS 规则、urltest 评分、出口 IP 均不变；
- 只有候选 ≥2 时才竞速；单入口、UDP、开启 TFO、带 detour 的出站全部走原逻辑；
- 入口全挂时无法恢复（同一台节点，物理限制）；
- 与 `connect_retry` 互补：入口层失败后，整条连接仍可按预算重试。

### 实测（路由器真实环境，iptables 仅作用于路由本机到目标入口）

| 场景 | 关闭（原版） | 开启 |
|---|---|---|
| 正常 | 3/3 | 3/3（日志：`pinned ... via 118.145.138.157`） |
| 封 sdwan 入口（RST） | 0/6 | **6/6**（自动切到 cdn，日志 `entry failover`） |
| 封 cdn 入口（RST） | 000 | 200，出口 IP 不变 |
| 两个入口全封 | 0/2 | 0/2（预期） |

实现注意：`DefaultDialer` 实现 `ParallelNetworkDialer`，因此 `NewResolveDialer` 返回的是
`resolveParallelNetworkDialer`，它**重写了 `DialContext`** 并直接调用 `DialParallelNetwork`。
入口切换的钩子必须同时放在 `DialParallelNetwork` 内，否则对 vless 等常规出站完全不生效
（本次实现中踩过一次）。

### 文件

- `option/route.go`：`RouteEntryFailoverOptions`
- `common/entryfailover/entryfailover.go`：池学习、判定、粘性、淘汰
- `common/dialer/race.go`：分段竞速
- `common/dialer/resolve.go`：接入点（`DialContext` 与 `DialParallelNetwork`）
- `box.go`：注册服务、收集种子域名、生命周期
- `common/entryfailover/entryfailover_test.go`、`common/dialer/race_test.go`

### 误判风险与防护

「同一末级域」是启发式判据，理论上存在误判（例如同一域名下挂了不同产品线、入口按负载均衡
指向不同出口）。防护分四层：

1. **收紧判定阈值**（默认值）：
   - 一个入口 IP 必须被 **≥3 个节点域名**共用（`min_shared_domains`，ddc 实际为 90 / 22）；
   - 该域唯一地址数 **≤8**（`max_zone_addresses`，留出服务商轮换入口的余量）；
   - 仅统计 IPv4。
2. **可选白/黑名单**：`include_zones` / `exclude_zones`（按末级域后缀匹配），发现异常机场时
   一行排除，不影响其它节点。
3. **握手失败即降级**：某个入口被选中后，如果完整的出站握手失败，`route/conn.go` 会调用
   `ReportOutboundFailure`，取消它的「上次成功」标记，下一次优先尝试其它入口，不会一直粘在
   错误入口上。
4. **无法自动防护的一条**：如果机场故意让不同入口对应不同出口，客户端无法感知；启用前应
   用同一节点分别经两个入口连接一次并比较出口 IP（本线路已验一致）。

其余默认行为不变：候选只有 1 个、UDP、TFO、detour 出站都走原逻辑；`enabled=false` 时与上游一致。

```json
"route": {
  "entry_failover": {
    "enabled": true,
    "fallback_delay": "500ms",
    "min_shared_domains": 3,
    "max_zone_addresses": 8,
    "exclude_zones": []
  }
}
```

### URL 测速 / urltest 复用同一套重试（2026-12-12）

`common/urltest.URLTest` 现在读取 `route.connect_retry` 策略（box 启动时注册为服务）：

- 开关关闭 → 单次探测，与上游一致；
- 开启 → 同一次探测内部重试，整轮（含等待）受 `budget` 硬上限约束，同时受调用方超时约束
  （面板测速的 `timeout` 参数、urltest 自身超时）；
- 一次探测分配一个连接 token，重试共用，熔断计数与强制测速只记一次；
- 面板/HTTP 处理器的 `r.Context()` 原先不携带实例服务，已在 clash API 的 `http.Server`
  上设置 `BaseContext` 指向实例 ctx，否则 UI 测速拿不到策略；
- 探测延迟按「成功那一次」上报，失败尝试只消耗预算时间。

实测（iptables 只拒绝**第一条**到节点端口的新连接）：关闭时首个测速返回 503；开启时自动
重试并成功。注入 1/3 失败时，8 次探测中 `off` 出现 503、`on` 为 0 次（其余 504 是节点自身
卡顿，两种配置都有）。

### 入口固定时机（2026-12-12）

原先在 **TCP 连接成功** 时就固定入口。若共享池里的某个 IP 只是 TCP 可达、实际是另一个后端，
会造成：

- 用户连接：握手失败一次，重试耗尽后才降级；
- 面板/urltest 探测：TCP 成功就重新固定错误入口，而探测失败不降级，可能反复固定回去。

现在改为：拨号器只把「本次候选胜出地址」按连接 token 记入 pending；**完整出站握手成功后**
（`route/conn.go` 与 `common/urltest` 的 Confirm）才真正固定；失败则 Discard。没有 token 的
拨号路径保持原来的立即固定行为。

### 入口互通性核实（2026-12-12）

同一末级域的两个入口 IP 对**同一节点**是否等价，用当前 IP 实测（server 直接填 IP）：

| 节点 | 经 sdwan 入口 | 经 cdn 入口 |
|---|---|---|
| `19184.sdwan…:5463` | `114.44.101.93` | `114.44.101.93` |
| `56141.cdn…:8920` | `23.138.76.142` | `23.138.76.142` |

出口 IP 完全一致，说明该服务商的入口按端口转发、与节点无关，池的归组在这套配置上是正确的。

### 入口池的两处修正（2026-12-13）

1. **只对节点服务器拨号生效**：原先钩子挂在 resolve dialer 上，DNS 传输（DoH/DoT 的
   `dns.alidns.com`、`dot.pub`）也会被观察并参与竞速。现在 `dialer.NewOutbound` 显式打开
   `EntryFailover`，只有协议 outbound 的服务器拨号器参与；DNS 传输、NTP、REALITY 握手等
   使用 `dialer.New`，不参与。
2. **修复 Confirm 永远拿不到管理器**：`ConnectionManager` 原先在入口池管理器注册**之前**
   创建，构造函数里取到的是 nil，导致用户连接成功后无法 Confirm（只有 urltest 探测正常）。
   已把入口池初始化移到 `NewConnectionManager` 之前。

修正后的行为：用户连接与探测都能在完整握手成功后固定入口；日志不再出现 DNS 域名。

### 探测重试日志（2026-12-13）

`connectretry.Do` 增加 `logger.Logger` 参数，urltest 探测的重试现在会输出：

```
urltest: connect retry attempt 2/4: <err>
urltest: connect retry stopped after attempt 1: <err>
urltest: connect retry failed after 4 attempts: <err>
```

均为 debug 级别。注意：如果单次尝试就耗尽了调用方超时（例如面板测速 5s、节点黑洞
5s 拨号超时），则不会发生重试，日志会显示 `stopped ... context deadline exceeded`——
这类节点是真实不可达，重试无法恢复。

## 十七、beta.1 基线升级（2026-12-13）

- 新基线：`v1.15.0-beta.1-reF1nd` = `6b91b2e45`（上游 `reF1nd-testing` 强推后）
- 旧基线：`v1.15.0-alpha.18-reF1nd` = `3db891767`
- 同步方式：`git rebase --onto v1.15.0-beta.1-reF1nd v1.15.0-alpha.18-reF1nd mustang`
- 重放 **25 个补丁提交**；冲突 1 处：`constant/proxy.go`（mieru 与 IKEv2 的分支插入位置重叠），
  保留双方（IKEv2 Client/Server + Mieru）
- 新依赖：`github.com/sagernet/sing-ikev2` / `sing-openconnect` / `sing-openvpn` /
  `filippo.io/bigmod`，用 `GOPROXY=https://goproxy.cn,direct go mod download` 补齐
- 备份 tag：`mustang-pre-beta1` -> 旧版本 `11458cbc0`
- SFA 壳：`shell_ref` 恢复为 `reF1nd-testing`（内核基线已是 beta.1）

## 十八、自动 ECS（auto_client_subnet，2026-12-14）

### 目标

启动和周期性探测底层真实网络出口 IP，自动转换为掩码前缀（IPv4 默认 /24、IPv6 默认 /56），
作为所有 DNS 查询的默认 EDNS Client Subnet。仅需 `"dns.auto_client_subnet": {"enabled": true}`，
其余参数全自动；显式规则 `client_subnet` / `remove_client_subnet` 仍然优先。

### 探测链路（全部自动，无需手写工作参数）

- **直连拨号器**：复用 `common/dialer.NewDefault(ctx, option.DialerOptions{})`，自动继承
  `route.default_mark`（当前 ShellCrash 为 7894）、`tun.auto_redirect_output_mark`、
  `route.auto_detect_interface` 绑定，Android 走平台 `AutoDetectInterfaceControl`（VPN protect），
  Windows/Linux/macOS 走默认接口绑定；不经过路由规则/代理/TPROXY。
- **独立 bootstrap DNS**：直连 UDP/TCP 53 查询 IP 字面量的公共 resolver（默认
  223.5.5.5、119.29.29.29、114.114.114.114、1.1.1.1、8.8.8.8），完全绕开 sing-box DNS /
  fakeip；解析结果过滤 fakeip（198.18.0.0/15、fc00::/7）、私有、CGNAT、链路本地等。
- **方法 A**：HTTPS 回显多 provider 并发探测，按 IPv4/IPv6 分别用 A/AAAA 解析并强制对应地址拨号；
  默认 `myip.ipip.net`、`ip.sb`、`ifconfig.me/ip`、`icanhazip.com`、`ipinfo.io/ip`、
  `api.ipify.org`；响应严格提取合法公网地址，多来源投票，单票变化需连续两轮确认。
- **方法 B**：STUN UDP Binding Request（XOR-MAPPED-ADDRESS），默认
  `stun.chat.bilibili.com:3478`、`stun.cloudflare.com:3478`、`stun.l.google.com:19302`。
- **方法 C**：`route.NetworkManager.DefaultNetworkInterface()` 本地接口 global unicast 兜底。
- 失败保留上次成功值；默认每 **60 分钟**刷新（`refresh_interval`），变化时原子替换并在 info
  日志打印前缀与来源；首轮未成功时每 30 秒重试。
- 自动绕行缺失时会打 warning（不静默失效）：Android/平台接口模式下若
  `route.auto_detect_interface` 关闭会提示开启；平台未实现 `AutoDetectInterfaceControl`
  （VpnService protect）也会提示；Linux/Windows/macOS 下若 `auto_detect_interface`、
  `default_mark`、`tun.auto_redirect_output_mark`、`bind_interface` 全都没有也会提示。
- 启动等待（`startup_wait`，默认 3 秒）：首轮探测进行中时，尚未带 ECS 的 DNS 查询会等待探测完成
  或超时后再发出，避免启动瞬间节点 GeoDNS 按无 ECS 返回非最佳线路；超时仍未完成则照常放行，
  已成功的规则显式 `client_subnet` / `remove_client_subnet` 不等待。

### 配置

```json
"dns": {
  "auto_client_subnet": { "enabled": true }
}
```

可选覆盖：`ipv4_prefix`、`ipv6_prefix`、`refresh_interval`、`startup_wait`、`timeout`、`providers`、
`stun_servers`、`bootstrap_dns`、`use_interface_fallback`、`sync_dns_strategy`。与
`dns.client_subnet` 互斥，同时配置会报错。

探测状态更新后会同步动态覆盖 Router 的默认 `dns.strategy`：双栈可用 → `prefer_ipv6`；
仅 IPv4 → `ipv4_only`；仅 IPv6 → `ipv6_only`；尚无探测结果时保持启动时的原配置。规则/解析器
显式指定的 `strategy` 仍然优先，不受此动态默认值影响；每次变更会打印
`auto client subnet: dns strategy set to ...`。该同步默认开启，需显式设置
`"sync_dns_strategy": false` 才会关闭（关闭后仅更新自动 ECS 前缀，不修改 `dns.strategy`）。

### 接入点

- `dns/auto_client_subnet.go`：探测、bootstrap、STUN、状态管理（`Router.Start` PostStart 启动，
  `scope.Add` 取消）。
- `dns/client.go`：`resolveClientSubnet` 按查询类型选择 v4/v6 前缀；`prepareExchangeMessage`
  与缓存 key 共用同一次解析结果；前缀变化自动切换缓存 key，旧缓存自然失效。
- `option/dns.go`：`AutoClientSubnetOptions`。

### 验证

- 单测：回显解析（纯 IP/中文文本/JSON/标签前缀/拒 fakeip 与私网）、默认值、前缀按 A/AAAA
  选择、单票待确认/双票立即生效、STUN XOR-MAPPED-ADDRESS 解析、bootstrap/STUN 地址校验、
  规则优先级。
- 本机 mock DNS 实测：A 查询收到 `family=1 src=/24 ip=14.219.91.0`，AAAA 查询收到
  `family=2 src=/56 ip=240e:03bc:0064:0f00::/56` 前 56 位。
- JDCloudAX6000 路由器实测：直连拨号器（default_mark=7894）自动探测成功，
  `ipv4=14.219.91.0/24 ipv6=240e:3bc:64:f00::/56`，DNS 查询携带 ECS 正确到达测试服务器；
  多个 provider 成功（myip.ipip.net / ifconfig.me / icanhazip.com / ipinfo.io），
  `api.ipify.org` 在本地线路被拒连接，`ip.sb` 响应解析失败，已自动由其它来源投票完成。

## 十八、beta.2 基线升级（2026-12-19）

- 新基线：`v1.15.0-beta.2-reF1nd` = `33ab127b4`（上游 `reF1nd-testing` 强推后）
- 旧基线：`v1.15.0-beta.1-reF1nd` = `6b91b2e45`
- 同步方式：`git rebase --onto v1.15.0-beta.2-reF1nd v1.15.0-beta.1-reF1nd mustang`
- 重放 **30 个补丁提交**；冲突 4 处：
  - `constant/proxy.go`：mieru 与 IKEv2/SSTP 的分支插入位置重叠，保留双方（`VPNIKEv2`/`VPNSSTP` + `Mieru`）
  - `protocol/group/loadbalance.go`：`LoadBalanceGroup` 字段冲突（上游新增 `selectPreMatchFn`/`commitCandidateFn`），保留双方及 exclude/interrupt 字段
  - `route/conn.go`：import 冲突，保留 `adapter/endpoint` 与 `common/connectretry`
  - 上游删除 `docs/configuration/dns/server/group*.md`、`docs/configuration/outbound/loadbalance*.md`，对应文档修改随上游删除
- 备份 tag：`mustang-pre-beta2` -> 旧版本 `de50874b0`
- 验证：`go build ./...`（除既有 boxdd linkname 问题）、`go test ./dns/... ./protocol/group/... ./protocol/mieru/... ./protocol/sudoku/... ./route/... ./common/entryfailover/... ./common/connectretry/... ./common/urltest/... ./option/...` 全部通过
- SFA 壳：`shell_ref=reF1nd-testing`（`1.15.0-beta.2-reF1nd`，Go 1.27.5）

## 十九、beta.6 基线升级（2026-12-25）

- 新基线：`v1.15.0-beta.6-reF1nd` = `347b973c8`
- 旧基线：`v1.15.0-beta.2-reF1nd` = `33ab127b4`
- 同步方式：`git rebase --onto v1.15.0-beta.6-reF1nd v1.15.0-beta.2-reF1nd sync-beta6`
- 重放 **39 个定制提交**；冲突 2 处：
  - `protocol/group/loadbalance.go`：上游改为 `option.OutboundReference` + `bindOptionalMembers`，重复 tag 校验已在 `bindMembers` 完成；保留 `exclude_threshold` 非负校验，去掉重复 tag 校验，保留 `interrupt_exclude` 警告与 excluder 初始化
  - `protocol/tailscale/dns_transport.go`：上游重构 Tailscale DNS transport 并移除了 `dialer.NewResolveDialer` 路径；原提交中给该调用补 `EntryFailover=false` 的改动已不再适用，直接采用新版上游文件
- 备份 tag：`mustang-pre-beta6` -> 旧版本 `bc592e545`
- 验证：`go build ./...`（除既有 boxdd linkname 问题）、`go test ./common/outboundquality/... ./common/dialer/... ./protocol/group/... ./option/... ./protocol/mieru/... ./protocol/sudoku/... ./dns/... ./common/entryfailover/... ./common/connectretry/... ./common/urltest/... ./route/... ./experimental/observability/...` 全部通过；`common/netns` 因当前容器无 namespace 权限失败（环境限制）
- SFA 壳：`shell_ref=reF1nd-testing`（Go 1.27.5）

## 二十、beta.7 基线升级（2026-12-30）

- 新基线：`v1.15.0-beta.7-reF1nd` = `846ffdc18`（上游 `reF1nd-testing` 强推后）
- 旧基线：`v1.15.0-beta.6-reF1nd` = `347b973c8`
- 同步方式：`git rebase --onto v1.15.0-beta.7-reF1nd v1.15.0-beta.6-reF1nd sync-beta7`
- 重放 **42 个定制提交**；冲突 2 处：
  - `dns/transport/group.go`：上游 beta7 新增 `dns/transport/group.go`（并发组查询、`DNSTransportWithEnvironment` 与 `Environment()` 缓存隔离），与 Mustang 的 `round_robin` / `exclude_threshold` 形成 add/add 冲突；合并保留上游 `Environment()` 和接口断言，同时保留 Mustang 策略、15 分钟熔断剔除、context/message 隔离与取消处理
  - `dns/transport/group_test.go`：合并保留上游 `TestGroupTransportEnvironmentAndCacheIsolation` 与 Mustang 的 round_robin/熔断/取消测试
  - 上游新增的 `protocol/group/loadbalance_urltest_test.go`、`protocol/group/pause_overlapping_test.go` 使用旧构造函数签名，补充适配 Mustang 新增的 `excludeThreshold` / `interruptExcluder` / `quality` 参数
- 上游同步更新 `sing` / `quic-go` / `sing-quic` / `sing-tun` / `sing-wireguard` / `sing-ffi` 等依赖
- 备份 tag：`mustang-pre-beta7` -> 旧版本 `fa1a99977`
- 验证：`go build` 全部包（排除既有 boxdd linkname 问题）；`go test ./common/outboundquality/... ./common/dialer/... ./protocol/group/... ./option/... ./protocol/mieru/... ./protocol/sudoku/... ./dns/... ./common/entryfailover/... ./common/connectretry/... ./common/urltest/... ./route/... ./transport/sudoku/... ./experimental/observability/...` 全部通过
- SFA 壳：`shell_ref=reF1nd-testing`（`1.15.0-beta.7-reF1nd`，Go 1.27.5）

## 二十一、loadbalance / urltest quality 降级连带断线（2026-12-30）

- 新增 `loadbalance` 与 `urltest` 共用的 `quality.interrupt_degraded_connections` 配置，默认 `true`；敏感节点组可设为 `false` 关闭。
- 仅当叶子节点新进入 `degraded` 且组内仍存在可用且未降级的健康候选（即确实会被剔除）时触发；按真实叶子 tag 中断其现存连接，普通路由连接和 TUN pre-match flow 都通过 `MemberConnectionTracker` 追踪。
- `loadbalance` 侧兼容策略：
  - 连接追踪启用条件由 `exclude_threshold > 0 && interrupt_exist_connections` 扩展为 `健康排除断线 || quality 降级断线`，保留原有健康排除逻辑不变。
  - `exclude_threshold` 失败熔断与 `recordFailure` 仍只按 `interrupt_exist_connections` 决定是否断线；`quality` 断线独立由 `interrupt_degraded_connections` 控制，默认开启。
  - `interrupt_exclude` 在任一断线策略启用时初始化（不再依赖 `exclude_threshold` / `interrupt_exist_connections`），其全部规则（domain_suffix / package_name / process_name / process_path / port / rule_set）同时保护健康排除断线与 quality 降级断线；命中规则的连接不会被任何一方断开。
  - 两类断线共用按真实叶子 tag 的 `trackedConns` 和 `connAccess`；同一连接只会被关闭一次，保护连接会被跳过。若两者先后触发，后触发的路径发现已清理则不重复操作。
  - `LoadBalanceGroup` 增加 quality 样本监听（1 秒防抖）以便无新连接时也能触发评估，并在 `Close` 时移除监听；`healthyAvailable` 使用 `aliveForMetadata` 校验（含历史与健康排除状态），避免没有可用健康候选时误断线。
- 同一个降级周期只触发一次；节点恢复健康后清除状态，下一次降级会再次触发。全部成员都 degraded、没有健康候选时不主动断线。
- 只影响被剔除叶子的连接，不影响其他健康叶子的连接；`urltest.interrupt_exist_connections` 原有切换全局断线逻辑保持不变。
- 测试：`protocol/group` 覆盖默认开启、显式关闭、单叶子中断、重复评估不重复断线、恢复后再次降级、全部降级不断线、启用 `fallback` 的 `urltest`、`loadbalance` 的 `interrupt_exclude` 保护、无新选择时的样本监听触发、`interrupt_exist_connections=false` 与 quality 默认断线共存；`route` 覆盖 TUN flow 成员追踪；普通与 `-race` 相关测试通过。
- `quality.window` 默认值从 `15m` 调整为 `30m`（更稳定地反映近期吞吐，减少偶发抖动误判）；样本环容量同步从 128 提升到 256，覆盖 10 秒周期采样约 42 分钟，避免长连接在 30m 窗口内被环容量提前截断。`min_goodput_mbps` 默认值从 `5` 调整为 `7`。`loadbalance` 与 DNS 的 15 分钟 `exclude_threshold` 熔断窗口不变。
- Windows 发布包修复：`sing-tun` 在 beta.7 改为从 exe 同目录加载 `wintun.dll`，构建流程同步上游 `stage_wintun`，发布 zip 现在包含 `wintun.dll`、`licenses/wintun.txt` 和 `libcronet.dll`，替换核心时需将随包 DLL 一并放到核心同目录。
