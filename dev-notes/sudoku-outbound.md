# Sudoku 出站移植与联调记录

更新时间：2026-11-28
基线：`mustang`（reF1nd-testing@cd36ee30e / v1.15.0-alpha.14）

## 一、范围

只注册出站（`RegisterOutbound`），不提供入站，与 mieru 同策略。

- `transport/sudoku/`：协议实现（ws 隧道 + KIP 握手 + obfs 编解码 + 记录层 + UoT）
- `protocol/sudoku/outbound.go`：出站
- `option/sudoku.go`：`SudokuOutboundOptions`
- `constant/proxy.go` / `include/registry.go`：类型与注册接线

对齐目标为 Mihomo `Meta` 分支的 `transport/sudoku`（实测 Mihomo 可用同一订阅）。

## 二、关键实现点（与 Mihomo 逐文件对齐）

| 组件 | 说明 |
| --- | --- |
| ws 隧道 | 改用 `github.com/gobwas/ws`（与 Mihomo 同款），`coder/websocket` 已移除。路径为 `/<path_root>/ws` |
| ws 请求头 | `applyWSHeaders` 只发 UA/Accept/Accept-Language/Accept-Encoding/Cache-Control/Pragma + `X-Sudoku-Tunnel` + `X-Sudoku-Version`。**不能**再设 `Host`/`Connection` |
| ws 鉴权 | `Authorization: Bearer <token>` + `?auth=<token>`，token 由 `ClientAEADSeed(key)` 派生 |
| obfs 编解码 | 整体替换为 Mihomo 新版（`table/layout/ascii_mode/conn/packed/encode/downlink/...`），directional 走原生 `Table.OppositeDirection()` |
| 写方向 | 必须用官方 `sudoku.NewConn(...)` 编码（早期自写的 `obfs_writer.go` 已删除） |
| KIP 握手 | `kip.go` / `handshake_kip.go` / `session_keys.go` / `crypto/record_conn.go` 全部对齐；客户端发 ClientHello → 读 ServerHello → X25519 → `RecordConn.Rekey` |
| 建连期握手 | early-handshake：KIP ClientHello 放进升级请求的 `?ed=` 参数，ServerHello 从响应头 `X-Sudoku-Early` 取回，服务端支持时省一个 RTT；不支持则自动回退到隧道内握手（与 Mihomo 一致） |
| 会话首帧 | TCP：`WriteKIPMessage(conn, KIPTypeOpenTCP, socks5Addr)`。**不是**裸 SOCKS5 地址 |
| UDP/UoT | TCP 握手后发 `KIPTypeStartUoT`，随后为 `u16 addrLen \| u16 payloadLen \| addr \| payload` 帧。回程地址只接受 IP 字面量，不做 DNS |
| 地址编码 | `AppendAddress` 与上游一致：IPv4-mapped IPv6 编成 IPv4，IPv6 zone 丢弃 |
| 路径校验 | `http_mask_path_root` 在 `Validate()` 里校验（单段 + `[A-Za-z0-9_-]`），避免拼错时静默退化成 `/ws` 导致看不懂的 404 |
| 服务端路径 | 已删除（本项目不出接入站）。旧版 pre-KIP + 自造 UoT magic 的实现与实际协议不符 |

## 三、踩过的坑（按现象）

1. `expected handshake response status code 101 but got 404`
   - 原因是 `http.Transport` 走了环境代理（`ProxyFromEnvironment`），请求被代理返回 404。换 gobwas 直连后消失。
2. `EOF`（ws 层）
   - 我们的请求头里带了 `Host` 和 `Connection: keep-alive`，与 ws 握手自带的同名头重复 → 服务端直接断开。删掉后得到 101。
3. `INVALID_SUDOKU_MAP_MISS`
   - 下行模式不匹配：订阅是 `enable_pure_downlink: false`（packed 下行），本地默认 `true`。
4. ws 101 后立刻 `EOF` / `ws closed: 1000`
   - 握手后直接发裸地址，服务端按 KIP 消息解析失败。改为 `KIPTypeOpenTCP` 后正常。
5. `unexpected HTTP response status: 404`（sing-box 内）
   - 测试配置里的凭据抄漏了字符（sg 的 key 42 vs 43，de 的 key/path_root 都缺字符），ws 鉴权失败。
     用 Mihomo 官方内核跑同一份配置同样 404，可确认与实现无关。

## 四、实测结果（2026-11-28，本机）

| 节点 | 结果 |
| --- | --- |
| 新加坡（`up_entropy_down_ascii`） | `https://www.gstatic.com/generate_204` → **204**，`www.google.com` → **200** |
| 美国（`up_ascii_down_entropy`） | **204**，`www.google.com` → **200** |
| 德国（`prefer_entropy`） | **204**，`www.google.com` → **200**，`api.ipify.org` → **200** |
| 新加坡 UDP | DNS 查询经 UoT 到 `8.8.8.8:53`，收到 65 字节响应（ID 匹配） |

三个节点都走了 early-handshake（服务端在升级响应里回了 ServerHello）。

### 德国节点那次 404 的结论

不是协议实现问题，是抄录的凭据缺字符。用 Mihomo 官方内核做对照实验可以定性：

| 客户端 | 新加坡 | 德国（错误凭据） |
| --- | --- | --- |
| Mihomo v1.19.34 | 204 | 404 |
| 本实现 | 204 | 404 |

换成订阅原文（key 43 字符含 `...JfKjfzzMi8`、path_root 43 字符 `t0YvG8Gui3lvP60XpCjAT_VDoo3P4PgtZ7L01bmvwEM`）后立刻 **204**。

> 这个方法值得记住：拿 Mihomo 官方内核跑同一份配置，可以快速区分「凭据/服务端问题」和「本实现没对齐」。以后遇到单节点异常先跑这个对照。

离线回归测试（`go test ./transport/sudoku/...`）：

- UoT 帧布局、多帧往返、地址填充丢弃
- 四种 ascii 模式的上行编解码往返、packed 下行往返、directional 表契约
- ws 鉴权 token 的生成/校验/过期/错 key 矩阵
- 地址编码往返（IPv4/IPv6/域名/IPv4-mapped/zone 丢弃）

编译验证：windows amd64 / linux amd64 / linux arm64 三平台。

## 五、未做

- `multiplex: on`（KIP 会话复用，需要 `multiplex/` 子包）
- `stream`/`poll` 模式的建连期握手（当前会自动回退成「隧道建好后再握手」，功能正常但多一个 RTT）
- 入站（server）侧
