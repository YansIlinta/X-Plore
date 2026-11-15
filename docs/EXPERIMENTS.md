# X-Plore 索引实验块（504）

本文件是 330 实验设计的已实现增量：只提供进程内的房间订阅索引微基准与合成负载 runner。完整系统矩阵、真实 broker/数据库实验、五分钟端到端负载仍属于后续 R05/R07，不能把这里的数字称为弹幕吞吐或网络 P99。

| 配置/实验轴 | 可运行值 | 共同合同 |
|---|---|---|
| `index.impl` | `gomap`（默认）、`hotring` | 同一 `SubscriptionIndex`：Add / Remove / Snapshot / Rooms，保留连接对象身份和反向索引。 |
| runner `--index.impl` | `all`（默认）、`gomap`、`hotring` | all 是配对矩阵选择，不是服务端配置值。 |
| runner `--buckets` | `32`（默认）、`256`、`4096` | 同一轮两实现桶数相同；其他桶数仅作链长诊断，单独标表。 |
| 房间数 | `1000`、`100000` | 每房永久保留一个不同 Connection；另一个 Connection 用于交替 Add/Remove。 |
| 有限 Zipf 指数 | `0.8`、`1.0`、`1.2` | CDF 逆采样；不使用只接受 s>1 的 `rand.NewZipf`。 |
| 读写比 | `99:1`、`90:10` | 读是实际 Snapshot（含切片分配）；一次写操作只执行一次 Add 或 Remove。 |

默认主矩阵是 2 实现 × 2 规模 × 3 指数 × 2 读写比 = **24 格**。默认 32 桶沿用服务端基线；100000 房时平均链长约 3125，长链本身是需要测量的成本，不能悄悄用更多桶替换主表。

## 运行

在允许构建的实验主机执行；仓库不含主机地址、账号或本机工具路径。

```bash
GO_BIN="$(command -v go)" GO_LOCK=/tmp/opsagent_go.lock \
  bash scripts/index_matrix.sh --out "$HOME/xplore-index-run-001"
```

`--out` 必须是尚不存在、位于源码树以外的绝对目录，避免覆盖旧证据。`GO_BIN` 可设为 Go 1.25+ 可执行文件绝对路径，`GO_LOCK` 必须是绝对路径。runner 默认 `GOMAXPROCS=2`；实际值写入 `environment.txt`。所有 Go 命令使用相同 flock 串行执行，且 test 使用 `-p 1`，不会自动跑全仓测试。

```bash
# 单实现排查；不构成配对结论。
bash scripts/index_matrix.sh --out "$HOME/xplore-index-run-002" --index.impl hotring
# 辅助链长诊断；与默认 32 桶主表分开。
bash scripts/index_matrix.sh --out "$HOME/xplore-index-run-003" --buckets 256
```

runner 依次运行轨迹生成器定向测试、Go benchmark、主矩阵小负载、漂移负载。总硬限 540 秒包含等待共享锁、编译、初始化与测量；超时/测试失败退出非零，原样日志和 `exit-code.txt` 保留。100ms benchtime 只指每格测量目标，不包含建表；`B.Loop()` 每格仅建表一次，避免旧式 b.N 校准重复初始化。整轮真实起止时间为 `start.txt` / `end.txt`。

输出：`benchmark.log` 为 Go 原样 ns/op、B/op、allocs/op；`load.log` / `drift.log` 包含测试结果和逐格/逐窗 JSON；完整成功后抽取 `metrics.jsonl`。失败时直接读取已有原样日志，不能用下一次成功覆盖失败目录。并发正确性和 `-race` 由验收单独执行，性能 runner 不混入 race 仪器开销。

## 轨迹与指标含义

- 固定 seed=17，先随机置换房间 rank，再有限 Zipf 采样。写操作在每 100 次中的前 1 或 10 次发生，避免实现间读写比例波动；这是合成的短写突发，不是真实用户轨迹。
- Go benchmark 每格预生成 100000 次操作并循环使用；轨迹生成和建表不计入 ns/op。两实现从相同初态各自执行同一轨迹，各预热 20000 次。固定轨迹重复会产生缓存效应。
- 小负载默认每格测量 20000 次（`INDEX_LOAD_OPS` 可覆盖），预热 20000 次；同格两实现输出相同 `plan_sha256`。哈希编码为每操作 8 字节 little-endian room ID 加 1 字节 write 标志。
- `mean_ns_per_op` 是逐请求计时和除以操作数，`p99_ns` 是 nearest-rank 的第 99 百分位。计时包括 `time.Now`/`time.Since` 开销，不能与没有逐请求时钟的 Go benchmark ns/op 混成同一口径。read/write P99 各自包含样本数；默认 99:1 的写样本只有 200 个，尾延迟估计较粗。
- `index_retained_heap_bytes` 是建表前后各一次 GC 后的 `HeapAlloc` 差值，包含桶、正向成员集、反向索引和 HotRing 节点。keys、Connection、计划、计时缓冲先创建并保活，不计入索引净保留量。它是初始化稳存 heap 的近似差值，允许运行时噪声，**不是 RSS、峰值内存或测量后的额外成员内存**。B/op、allocs/op 来自独立 Go benchmark。
- 每房使用独立的主连接和额外连接，真实 Snapshot 结果为 1 或 2 个连接；不模拟大房间数万连接的扇出复制成本。单线程闭环串行调用可以暴露算法成本，不能证明开放环排队、多核锁竞争下的吞吐。
- 20000 次预热不保证 HotRing 已收敛，尤其 100000 房 / 32 桶；`kind=steady` 仅表示热点分布固定，不宣称已经进入统计稳态。

## 热点漂移与追踪速度

单独运行两规模 × 两实现共 4 格；固定 s=1.2、99:1、所选桶数。每格 4 个阶段，每阶段默认 50000 次操作、每 5000 次打印一窗；`INDEX_DRIFT_PHASE_OPS` 与 `INDEX_DRIFT_WINDOW_OPS` 可覆盖，阶段必须整除窗口并至少有 3 窗。第 0 阶段从冷索引起步；之后每阶段把 rank 映射在随机置换数组中移动 `rooms/2+1`，使先前冷房变热。阶段之间不清理索引热度，完整轨迹生成在计时外。

每个窗口输出 P99、mean、阶段内累计操作数，以及当前 top 32 热 rank 的加权平均 head 距离。距离包含头节点一步，以 rank 的 Zipf 权重归一化；只在边界持读锁遍历，不向生产热路径加入逐次诊断计数。它是部分热点的结构诊断，不是全体请求的实际平均链长。

`tracking_ops` 定义为：加权距离 D 降到 `1+(D初始-1)/2` 以下，即把超过头节点必需一步的距离减半，并连续 3 个窗口成立时，第三个窗口末端的阶段操作数。初始距离恰为1表示被诊断热房已全部在各自桶头，记0，无需移动；若整个阶段没有确认，则保持 JSON `null`；gomap 没有环头，同样为 `null`。已确认的数值保留到本阶段末；后续窗口距离仍原样输出，所以可以识别再次恶化。这是本实验定义的门槛，不是论文通用追踪判据。这个指标只说明头指针向新热房移动，不等同 P99 已恢复、不推断网络切换速度，也不拿最后一个窗口事后定义“已稳定”。

## 结论边界

至少在配对主表列出两个实现的 ns/op、P99、allocs/op、B/op、heap 和相对差值；有收益、无明显收益、更差都如实记录。单 seed、单主机、短微基准只作探索，不宣称统计显著或实现超过 FAST'20 论文。性能比较需要重复独立 seed 和更长稳定运行才能推广；本轮不增加未授权的长实验。Go map 的常数开销、桶内长链、采样/计数写入、冷热变化、Snapshot 的共同分配成本都可能影响结果。
