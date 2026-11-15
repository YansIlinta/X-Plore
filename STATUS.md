# 当前证据
更新时间：2026-11-15T13:49:07.505929+09:00

- main/a837050 基线，R01/R02/改名未提交工作区基础上完成 R02b；未commit/push，未删除仓库文件。
- 默认实时通道已切为 redis_pubsub，direct 保留 HTTP/2 对照。config.Default、lab16g规划、运行配置默认、能力表/README/PROJECT已同步；历史库规划默认MySQL、PG对照。
- 实现：已提交FSM异步发布、普通及sharded Pub/Sub、静态多子频道（默认1）、按目标分组订阅、最后观众退订；prev缺口/断开/静默尾复用Replay。CounterStore Redis实现、本地点赞聚合周期INCRBY、在线HSET分量+独立过期/心跳、Edge进退房接线。
- 3号 Go1.27.3 + Redis8.0.5：定向race与go vet通过。direct/Redis同一五进程场景各14逻辑发送操作、13唯一接纳、39次完整Next展示（2 Edge/3客户端），顺序/重复违规0；初始10条在head轮询窗口前交付，第2–10条核LIVE。覆盖join/重连/view/seq跳号/静默尾/旧leader退出。
- 真Redis普通/sharded各3子频道、3事件、9交付；Redis停启后补拉及live恢复、最后观众退订均通过。两种通道同慢队列场景各12事件/24展示/Replay9，fast不被slow阻塞（内存历史fixture，真实transport）。
- 真实缓冲超限测试：Redis原生日志omem82016超过65536，订阅client id5→id8，252事件中Replay248，顺序/重复违规0。首轮因测试代理1KiB接收窗口导致EOF排空超过8s而FAIL；改64KiB后同真实超限条件定向race通过，未改变业务恢复实现或用主动断开替代。
- Redis计数真测试验证独立分量过期、活Edge不续死Edge、空房清理、周期聚合、计数错误不阻塞Edge；错误显式，歧义INCRBY不自动重试。点赞仅模块API，未加用户HTTP/WS协议。
- 原始命令、输出、首轮失败与文件SHA256在仓库外503任务REPORT/evidence；一次审查后仅定向复验。所有本单Go构建/test/vet仅3号串行，未跑全仓测试。测试Redis仅127.0.0.1/128mb/无持久化，已停止；无剩余Redis/测试helper进程。
- 运行说明：[R02b Redis](deploy/lab16g/r02b.md)、[direct对照](deploy/lab16g/r02.md)。限制：单Redis地址验证，未实现Cluster多节点发现/跨slot路由、自动SFAR或HotRing；无16G性能测量、Kafka/真实历史DB、生产认证/mTLS。原4096事件/8MiB正文/快照限制不变；无UI截图，ruff不适用。

## X-Plore 改名验收（502z）

- module/import 已统一为 `github.com/YansIlinta/X-Plore`；协议为 `api/xplore.proto` / `xplore.v1`，环境变量前缀为 `XPLORE_`，Redis 频道前缀为 `xplore:`。
- 全仓旧名称检索无匹配；仅命名与文档更新，77 个 Go 文件经命名替换和 gofmt 归一化与原实现一致，依赖版本不变。
- 3号 Go 1.27.3 串行 build、vet、全部现有测试（含 race）均通过：10 个有测试包、100 个顶层测试。Raft 模型 seeds=1..8，每 seed 200 次故障操作；房间 FSM seeds=1..4，每 seed 40 操作。R02 五进程 operations=14、accepted=13、delivered=26，顺序/重复违规均为0。
- protoc 28.3 已重新生成并核验 descriptor，字段/枚举/服务定义除名称外一致。当前没有生成 Go/gRPC 运行时代码，复现命令见 README。
- 原样输出、改名前基线和本单增量保存在仓库外的 502z 报告及 evidence 目录。本地工作目录未改名，未提交或推送。

## 504 可切换房间订阅索引

更新：2026-11-15T14:06:16.988375+09:00

- `index.impl=gomap|hotring` 已接入，默认仍为 gomap/32桶；实例侧 bbolt 房间索引不变。HotRing 式实现为固定有序环+统计移头，锁/GC与原论文差异见 docs/HOTRING.md。两种实现统一修复正反订阅表并发变更的原子性。
- 3号定向共同正确性、随机对拍（seed504/3000操作）、并发-race、网关接线和 go vet 通过。索引实验runner见 docs/EXPERIMENTS.md，源码树不存基准产物。
- 完成32桶主矩阵和4096桶诊断：各24格、seed17、100ms benchmark。32桶主表HotRing均未降低平均耗时；4096桶/1k房平均耗时更低但部分P99更差，100k房仍较慢。不据此改默认、不声称端到端扇出收益。
- 漂移口径为top32加权距离超出必需一步的部分减半、连续3窗确认；初始已在头记0。原绝对距离口径在短链不适用，已保留旧日志并定向重测。单机闭环短实验，无真实Socket/broker性能结论。原样证据和配对表在仓库外504交付报告。

## R03 归档与两源回放

更新：2026-11-15T15:30:15+09:00

- 已实现：已提交outbox独立导出、Raft持久发布checkpoint、固定Kafka分区、MySQL默认/PG对照事务HistoryStore、DB提交后连续Ack、generation隔离、两源Replay、接纳前4096事件/8MiB门禁，以及archived/六进程启动配置。
- 3号组件与定向race通过：真实单成员Raft/WAL/FSM接纳3条，内存EventLog/History归档2条，DB前缀+Raft后缀回放完整3条；未GC。SQL事务为sqlmock工装；覆盖三键异文、乱序/跳seq、旧generation、commit-before-Ack核验；DB暂停250ms回退与取消通过。
- 初轮SQL工装typed nil、旧配置/Memory预期失败及一次go.sum同步不完整均保留原始日志并定向修正；未掩盖首轮失败。定向room预算、scope、发布CAS与快照恢复通过；go vet通过。本机未编译，未跑全仓测试。
- 真Kafka+MySQL/PG全链与真实SQL事务锁行为为NOT_RUN；外部测试入口明确SKIP。独立16GiB环境的配置、启动器和可复现实验见 [R03运行说明](deploy/lab16g/r03.md)。静态assignment由DB提供持久写fence，不宣称broker跨进程generation fence或自动rebalance。
- 无性能胜出结论；不扩SFAR/索引、不做正文GC或R09长期快照/WAL改造。ruff不适用（无Python源码）；无UI截图。

## R04 首份正确性基线

更新：2026-11-15T18:43:35.636088+09:00

- 基于main/0d20cb1；R03最终37文件hash一致，未重审旧diff。新增测试与文档单次审查，后续仅新失败定向修正，业务算法未改。
- 新验收环境Go1.27.4、Redis8.0.5，cgroup16CPU/80GiB，GOMAXPROCS=8、go -p4、共享锁串行。seed506/32个同源请求，真实3 roomd+2 edged及Redis档race通过：34次HTTP尝试、32接纳、两端64展示（51 LIVE/13 Replay）、Raft Replay32；全字段、原ID、规范hash与prev链一致。
- 丢ACK原ID重试、leader同WAL/FSM重启、Edge新boot及Cursor补4条、静默尾Replay8条和恢复LIVE通过。Head补拉可合法先于live；恢复首条缺口会Replay，后3条窗口两端各有3条LIVE，未将纯Replay当live通过。
- 内存归档fixture race通过：32接纳、32同ID重试、History32/Replay32；暂停物化仍接纳，DB读暂停fallback32，DB前缀16+Raft后缀16，全History时不读Raft后缀，commit-before-Ack恢复通过。该档不是独立archived+Kafka/SQL真链。
- missing/duplicate/prev三个负例真实exit1且具备预期定位错误，正常对照成功。定向go vet与roomd/edged/archived构建通过。未重跑全仓套件；ruff不适用，无UI截图。
- 执行器缺工具、资源探针、代理联网以及三次过严LIVE模式断言失败均保留原始日志，定向修正后通过；没有将旧399测试代替本轮证据。
- [复现命令与分档边界](deploy/lab16g/r04.md)。真Kafka+MySQL/PG、真实SQL暂停恢复、独立六daemon全链和压力性能在本基线均为NOT_RUN；507接力真实连接/吞吐压测。本单只交首推检查清单，未commit/push，不宣称生产全链通过。
