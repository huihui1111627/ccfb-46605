# GuideFlow — 单条连接上的多请求复用协议与景区讲解器仿真台

景区多语种讲解器（两千多台）每台只有一条到服务器的连接，音频 / 字幕 / 图片 / 文字
全部在这条连接上多路复用。本项目用 Go 实现了：

- **自定义二进制分帧协议**（18 字节定长头 + CRC32 载荷校验），一条连接上并发跑多个请求；
- **本地网络仿真**：每连接独立的带宽整形（串行化）+ 单向传播延迟，全双工；
- **服务端 / 客户端**两套端点（`internal/server`、`internal/client`），共享 `internal/mux` 会话核心；
- **调度器**：严格优先级 + 同级加权轮转 + 依赖门控，优先级/权重可中途修改；
- **接收余量流控**：绝对窗口 `M = 已消费 + 接收余量 B`，调整 B 按新旧差值补正，
  补正为负时发送方额度变负并停发，直到接收方重新放开；
- **取消 / 语言组替代 / 预测推送 / 提示头与尾部字段** 等全部 7 项需求；
- **网页控制台**（原生 JS + Canvas，无外部依赖、无构建步骤）：连接列表、每请求进度、
  两端额度账本、干等时间占比、帧在连接上的真实交错时间线与帧表、对账面板、
  头部交付顺序、以及可实时下发的控制操作；
- **固定种子自测**：`cmd/selfcheck` 用固定种子模拟 300 台讲解器，随机资源大小 / 取消 /
  改优先级 / 余量补正 / 语言切换，并跑 7 个隔离特性用例；逐字节校验所有完成请求，
  持续审计两端接收能力计数，结束时严格对账。

## 运行

```bash
# 网页控制台 + 持续运行的仿真讲解器（默认 :8080；端口被占时换高位端口）
go run ./cmd/demo -devices 120 -seed 20261204 -addr 127.0.0.1:31277

# 压力画像（窄带宽 64–256kbps、延迟 40–200ms、慢消费 2–16KB/s、小余量）
go run ./cmd/demo -devices 60 -stress -addr 127.0.0.1:31277

# 固定种子全量自测（300 台 + 7 个特性用例），全绿时退出码 0（约 2 分钟）
go run ./cmd/selfcheck -n 300 -seed 20261204

# 全部测试（含 6 台验收流水线、12 台滞留回归、协议/调度/mux 单测，约 2 分钟）
go test ./... -count=1 -timeout 600s

# 或用 Makefile：make test / make selfcheck / make demo / make demo-stress
```

### 真实 TCP 上的服务端与客户端

`internal/server`、`internal/client` 是与仿真舰队共用的端点包；`cmd/guide-server`
与 `cmd/guide-client` 是一对走真实 TCP 套接字的独立命令，使用同一套自定义二进制帧、
同一条连接上多路复用多个请求：

```bash
# 终端 1：真实 TCP 服务端（确定性资源目录，与客户端同 seed）
go run ./cmd/guide-server -addr 127.0.0.1:32109 -seed 20261204

# 终端 2：单连接并发拉取 文本/字幕/音频(依赖字幕)/大图；中途改优先级、
# 把大图接收余量调到 2048 制造负额度再放开；逐字节校验并落盘
go run ./cmd/guide-client -addr 127.0.0.1:32109 -seed 20261204 \
  -lang zh -spot spot-01 -out ./guide-out -chaos=true

# 语言切换替代：小余量 + 慢消费让旧语言组在途时被替代，
# 验证 REPLACE_ACK 逐流 sent==recv 与退款总额
go run ./cmd/guide-client -addr 127.0.0.1:32109 -seed 20261204 \
  -lang zh -spot spot-04 -out ./guide-out-sw -chaos=false -switch en \
  -margin 8192 -drain-bps 4096 -timeout 90s
```

> 网页支持深链直接打开指定讲解器，例如 `http://127.0.0.1:31277/?conn=dev-0019`。
> 本机 8080 常被无关服务占用，建议用 `127.0.0.1:31277` 这类高位端口；
> 仪表盘地址即启动日志中的 `dashboard listening on http://...`。

打开浏览器访问该地址。页面左侧选择一条讲解器连接，中间是该连接上的全部请求、
语言组替代退款与帧交错时间线，右侧是对账结果与头部交付顺序。所有控制按钮通过
`POST /api/control` 实时作用于仿真中的客户端 / 服务端；`POST /api/cases`
可在网页进程内再跑一遍 7 个隔离特性用例。

## 协议

帧（大端）：

```
偏移  长度  字段
0     2     Magic = 0x4D58 ("MX")
2     1     版本 = 1
3     1     帧类型
4     1     标志（bit0 = END_STREAM）
5     1     保留
6     4     StreamID（客户端请求用奇数；服务端推送用偶数；0 = 连接级）
10    4     载荷长度
14    4     载荷 CRC32-IEEE
18    ..    载荷（控制消息为定长二进制编码；HINT/HEADERS/TRAILER 为 KV 头块）
```

帧类型：`HELLO/HELLO_ACK`、`REQUEST`、`HINT`（可多组临时提示头）、`HEADERS`
（正式响应头）、`DATA`（2KB 分块）、`TRAILER`（尾部字段，含 SHA-256 与校验结果，
带 END_STREAM）、`WINDOW_SET`（接收方绝对余量 M + 已收字节 R）、`CANCEL`、
`PUSH/PUSH_ACK`、`REPLACE/REPLACE_ACK`（语言组替代与逐流对账）、`PRIORITY`、
`PING/PING_ACK`、`ERROR`。

关键流控不变量（自测全程审计）：

- 发送方：`credit = 已知窗口 M − 已发字节 S`；只在 `credit ≥ 本块长度` 时发 DATA，
  因此任何一帧都不会超出接收方授予的天花板；
- 接收方：`M = 已消费 C + 余量 B`；`Received = Consumed + 接收缓冲`；
- `WINDOW_SET` 携带绝对 M 与累计 Received；发送方以新 M 直接覆盖（等价于按
  新旧差值补正额度），M 下调到 S 以下时 credit 为负，调度器跳过该流；
- 取消 / 替代后，已在路上的 DATA 仍被接收方计入 `Received`（上层丢弃但账本保留），
  链路可靠有序，最终 `服务端 Sent == 客户端 Received`、`服务端窗口 == 客户端 Advertised`；
- `REPLACE_ACK` 的逐流 `Sent` 在服务端 `stopMu` 临界区内快照，与发送循环的
  “选块→写→记账”线性化，不会漏掉正在序列化的最后一块。

## 需求对照

| # | 需求 | 实现与可见性 |
|---|------|--------------|
| 1 | 连接建立时/中途调整每个请求的接收余量，按差值补正，可为负并停发 | `REQUEST.InitialWindow`；网页每个请求的“接收余量”输入 + “新旧差值补正”（`WINDOW_SET`）；压力场景随机下调；专用用例 `negative-margin` 验证负额度、`starveMs>0`、调大后完成且逐字节正确。页面显示带符号 `还能发 C=M−S`，负值红色 ⛔ |
| 2 | 及时告知还能收多少，权衡通知频率；显示干等占比 | 接收方每 20ms 消费 tick，窗口增长 ≥4KB 或距上次通知 ≥250ms 且 M 变化即发；页面显示每请求/每连接 `干等占比`、干等毫秒数、`WINDOW_SET` 次数与窗口通知占线上字节比例 |
| 3 | 请求间依赖与权重，同级按权重分带宽，优先级中途可改 | `REQUEST.Deps`（如音频依赖字幕，依赖未完成不调度）；调度器严格优先级 + 加权累计轮转（权重 1–65535）；`PRIORITY` 帧中途改优先级/权重；页面可编辑并实时下发；`priority-contention` 用例：64kbps + 100ms 链路上大图传输中插入最高优先级音频，首字节 ≤3s（实测约 1.3s） |
| 4 | 客户端取消，服务端尽快停发；在路上数据正确计入能力计算，两端算法一致 | `CANCEL` 后调度器在下一块边界停止（最多一块 2KB 在序列化）；在途字节照常计入 `Received`；`cancel-inflight` 用例验证 Sent 稳定、`Sent==Received`、无完成结果；审计器持续校验 `Sent≥Received` 与接收账本恒等式 |
| 5 | 切换语言时新请求组替代旧语言组，停发并正确退还已占余量 | `REPLACE{OldGroup,NewGroup,Lang}` + 新组 REQUEST；服务端停止旧组全部流并回 `REPLACE_ACK`（逐流 Sent + 退款总额）；客户端释放旧组接收缓冲；`replace-refund` 用例验证退款总额=逐流 Sent 之和、双向对账相等、新组逐字节完成、旧组无完成结果；页面 Groups 面板显示每组退还字节 |
| 6 | 服务端主动推送高概率资源（音频→字幕），客户端可拒收，已有不重推 | 音频请求到达后服务端在偶数流 ID 上发 `PUSH`（含 key/size/sha/ForStream）；客户端策略 `missing-only/accept-all/reject-all`，已校验拥有的资源回 `PUSH_ACK{reject,already-have}`；网页可切策略、可对选中音频手动“推送字幕”；用例 `push-reject-already-have` 与 `push-accept` 均验证 |
| 7 | 响应头后追加尾部字段；正式响应前可发多组临时提示头；客户端按序交给上层 | 每资源发 2 组 `HINT`（X-Hint-Seq 1/2）→ `HEADERS`（含 SHA-256）→ DATA… → `TRAILER`（X-Checksum-SHA256/X-Verify/帧数，END）；客户端记录有序头部事件并校验序号/顺序/校验和；页面右侧“上层头部交付顺序”按到达顺序展示全部字段 |

## 自测结果

固定种子全量自测（`go run ./cmd/selfcheck -n 300 -seed 20261204`，压力画像：
64–256 kbps、延迟 40–200ms、慢消费 2–16KB/s、余量 8–64KB 并随机下调到 1–256KB）
最近一次完整运行（退出码 0，约 108s）：

```
seed=20261204 devices=300 pass=true
requests=1580 completed=968 byteVerified=968 integrityFail=0
cancelled=548 replaced=310 failed=0
push announced=484 accepted=484 rejected=0（批量场景策略为 missing-only；
  拒收已拥有资源的路径由专用用例 push-reject-already-have 确定性覆盖）
marginLowered=695 langSwitches=184
contention audio first-byte=1320ms (bound 3000ms)
7 个特性用例全部 PASS（byte-correct / priority-contention / negative-margin /
  cancel-inflight / replace-refund / push-reject-already-have / push-accept）
ledger audit: OK —— 两端接收能力计数始终一致，最终 sent==received、窗口收敛、读器存活
```

验收口径：

- 所有 `completed` 请求 `bytes.Equal(客户端重组字节, 资源库确定性内容)` 且 SHA-256 一致
  （本次 968/968）；
- 7 个特性用例全部 PASS；`go test ./...` 全绿（含 6 台规模验收流水线
  `TestSelfTestSmall` 与固定种子滞留回归 `TestStallRepro`）；
- 最终严格对账 `Audit(true)`：`sent==received`、`window converge`、读写器存活；
- 高优先级音频在大图争用下首字节等待 ≤ 3000ms（实测约 1.3s，最坏场景为一个
  2KB 分块在 64kbps 链路上的串行时间 ≈258ms + 传播延迟）；
- 失败时 `cmd/selfcheck` 退出码非 0 并打印逐条失败原因（含滞留流的双端账本与读器状态）。

开发过程中自测捕获并修复了一个真实竞态：混沌取消恰好落在服务端响应前奏
（HINT/HEADERS 发送窗口）时，`sendPrelude` 末尾的 `SetState(StReady)` 会覆盖
CANCEL 的 `StCancelled`，使流被“复活”并最终停在 `credit=0`。修复为
**终态粘性**（`Session.SetState` 不允许终态回退），并用帧事件采集回归测试复现验证
（修复前 N=12 复现 1 条滞留、210s；修复后 90s 内全部终态、零滞留）。

## 目录

```
Makefile
cmd/demo          网页 + 持续仿真舰队入口（30/120/200 台可配）
cmd/selfcheck     固定种子数百台自测 + 7 特性用例入口（退出码即验收结论）
cmd/guide-server  真实 TCP 服务端（同一套协议/调度/流控，供 socket 联调）
cmd/guide-client  真实 TCP 客户端（单连接整组请求、余量混沌、语言替代、落盘校验）
internal/proto    二进制帧与控制消息编解码（含 proto_test）
internal/link     带宽/延迟仿真的全双工 net.Conn 对
internal/mux      会话核心：分帧读写、流注册表、流控账本、单写者优先队列、帧事件（含 session_test）
internal/sched    优先级 + 加权轮转 + 依赖/额度门控选择器（含 sched_test）
internal/resource 确定性资源目录（内容/SHA/提示头/尾部字段/音频→字幕映射）
internal/server   服务端端点：请求生命周期、前奏头、调度循环、推送、取消/替代
internal/client   客户端端点：重组/校验、慢消费、窗口授予、推送决策、控制 API
internal/fleet    数百台设备编排、种子场景与混沌事件、快照 DTO、审计、特性用例
                  （smoke_test 6 台验收流水线、stall_repro_test 取消复活竞态回归）
internal/web      HTTP/SSE 服务与内嵌静态资源
internal/web/static  index.html / app.js / style.css（连接/请求/分组退款/帧时间线/对账/头部）
```

## 本次交付的复验记录（2026-12-07，当前工作区源码）

- `go build ./...`、`go vet ./...`、`gofmt -l` 干净；`go test ./... -count=1` 全绿
  （fleet 包 113s，含 `TestSelfTestSmall` 与 90s+ 的 `TestStallRepro`；新增
  proto/sched/mux 单测全部通过，WRR 权重比实测 3.00）。
- `go run ./cmd/selfcheck -n 300 -seed 20261204` 退出码 0、`pass=true`（约 108s）：
  1594 个请求、973 个完成请求**逐字节 + SHA-256 全部一致**、integrityFail=0；
  572 取消 / 303 替代 / 0 失败；7 个特性用例全部 PASS；
  高优先级音频在大图争用下首字节 1320ms（ bound 3000ms）；账本审计 OK。
- 真实 TCP 联调（`cmd/guide-server` + `cmd/guide-client`）：
  默认混沌批次 4 请求 + 预测推送全部逐字节正确；慢消费语言切换场景中
  旧组 audio/image 在途被替代，`ReplaceAck` 逐流 `sent==recv`（8273=8192+81，
  与首次按消费 81B 触发的窗口补正吻合）、退款 16546==逐流 Sent 之和，
  新语言组 3 请求与两条推送字幕全部校验通过，客户端退出码 0。
- 网页用真实 Chrome（CDP）验证：30 连接卡 / 160 请求卡 / 分组退款面板 /
  80 行帧表 / Canvas 时间线均渲染，**控制台 0 异常**，SSE 实时状态正常；
  零依赖 DOM harness（`UI_HARNESS_OK`）覆盖全部面板与新增分组面板。
