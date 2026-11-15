# X-Plore

X-Plore 是重新设计的重写版，不再采用 goim 式 Comet/Logic/Job 结构。旧 goim 版本已保留在 GitHub 的 `legacy-goim` 分支。当前版本完成 R04 正确性基线；真实 Kafka/SQL 全链与压力性能尚待验证。

R00 协议、R01 手写 Raft/持久房间状态机、R02 已提交流与客户端补链、R02b Redis 扇出和计数；设计入口 [PROJECT.md](PROJECT.md)，证据 [STATUS.md](STATUS.md)。默认实时路径是 roomd → Redis Pub/Sub → edged → WebSocket；`fanout.transport=direct` 使用 HTTP/2 直连作对照，不依赖 Kafka/数据库，不启动独立 relayd。

需要 Go 1.26 或更高版本；房间磁盘状态机使用 bbolt v1.5.0，WebSocket 使用 gorilla/websocket v1.5.3，HTTP/2 使用 Go 标准库，Redis 适配器使用 go-redis/v9 v9.7.3。构建与测试在具备所需资源的验证环境中串行运行；在仓库根目录执行：

```sh
go build -p 1 ./...
go vet -p 1 ./internal/raft ./room
RAFT_MODEL_SEEDS=8 RAFT_MODEL_STEPS=200 go test -p 1 -v ./internal/raft ./room -count=1 -timeout=180s
RAFT_MODEL_SEEDS=8 RAFT_MODEL_STEPS=200 go test -p 1 -race ./internal/raft ./room -count=1 -timeout=180s
```

协议文件为 `api/xplore.proto`，protobuf 包名为 `xplore.v1`，Go package 为 `github.com/YansIlinta/X-Plore/api/pb`。当前只生成协议 descriptor，尚未生成 Go/gRPC 运行时代码。使用 protoc 28.3 在仓库根目录重新生成：

```sh
mkdir -p out
protoc -I api --descriptor_set_out=out/xplore.pb api/xplore.proto
```

原规划配置入口 `-config <JSON> -check-config` 保留，例如 `go run ./cmd/roomd -config config/testdata/memory.json -check-config`；通过配置检查不代表启动服务。R02 使用显式 `-runtime-config <JSON>` 启动受控实验 roomd/edged，示例和启动方法见 [R02 实验说明](deploy/lab16g/r02.md)。全套 `config.plan.json` 是能力规划，不能替代运行配置；归档组件的真实接线见下文 R03，外部全链仍待验证。

## R01 接入下一单

`room.Open(path, room.Config{GroupID: ...})` 打开每成员独立 bbolt。将 `fsm.Apply`、`fsm.Snapshot`、`fsm.Restore` 传给 `raft.RuntimeConfig`，用 `raft.NewTransport(id, peers, listener)` 连接固定三个成员，再创建 `room.NewAuthority(runtime, fsm)`。Runtime 单 goroutine 顺序处理日志；三成员各有自己的 WAL 和 FSM 文件。HTTP/JSON Raft 传输目前用于隔离实验网络，未实现跨主机 mTLS。

业务先注册 `RegisterScope`，再用成员 incarnation 作为 owner 执行 `AcquireRoom`，通过 `Accept(ctx, owner, api.AppendRequest)` 接纳。`Tick` 复制逻辑时间，`RenewLease`、`AllocSeqBlock` 保留租约/号段语义；R02 的实验 roomd RPC 在 `internal/lab` 装配，生产认证与跨主机 mTLS 尚未实现。`Accept` 仅在 Propose 已 apply 后按日志 index 读取持久结果。错误为 typed `room.Error` 或 Raft/context 错误；网络超时由调用入口映射 UNKNOWN 并用原 key 查询，不能生成新 key 重试。

`GetStatus`、`ReadHead`、`ReadRange`、`ViewStatus`、`ListCommitted` 的 Authority 入口先做 Barrier；FSM 的同名方法只供本地 apply 后内部读取，不能直接作为线性一致网络入口。`ReadRange` 沿磁盘房间索引及真实 prev 链读取，允许接管后 seq 从 2 跳到 1001。

`InstallView(ctx, room, expected, plan)` 与 Accept 共用日志，返回实际 apply 时的 `BoundarySeq` 和 `InstallIndex`；`RetireView` 接收完整旧 Target 的 stopped/replay 记录，仅释放旧传输代。当前/上一未退休 view、退休记录、去重结果、正文及 outbox 索引均进入快照。R02 固定目标环/手动分片保留 Planner 接口，HTTP/2 direct 按已提交 view 发送。自动热度与 SFAR 规划算法留待后续。

R01 每组最多 4096 个事件、8MiB 规范正文，单条原文/正文各不超过 64KiB；没有正文 GC。快照仍一次载入内存，日志/控制结果也未做长期容量优化，不用于长时或大规模压测；R09 负责该部分。

## R02 接收与发送合同

默认 `edge.send_path=http_post`：`POST /send` 接纳业务消息，接收走 `/ws`。配置为 `ws` 时允许 WS append，两者复用同一 Append 路径。HTTP 请求可落到任意 Edge；房间客户端按固定房间组路由和明确 NOT_LEADER/NOT_OWNER 提示转向，网络超时只报告 UNKNOWN，客户端保留原业务 key 查询/重试。实验认证使用明确注入的身份映射，游客 UID=0 只收消息，不能靠请求体冒充 UID/scope。

默认连接按房间散列到可配置 bucket 的 map 集合；每桶 RWMutex，成员和反向连接索引的单项增删平均 O(1)。每连接有按字节限制的发送队列和单独写协程；房间短窗口合包只编码一次并共享字节。满队列按 slow_policy 丢弃并补拉或断开，不能让一个慢连接阻塞整个房间。`index.impl` 默认 `gomap`，可选实验实现 `hotring`；两者共享订阅合同，后者用有序环和采样移头。机制差异见 [HotRing 索引](docs/HOTRING.md)，可复现实验入口见 [索引实验](docs/EXPERIMENTS.md)。

join 先登记缓冲、取固定 accepted 边界 B、Replay 补齐，再续 live；客户端只把完整展示的事件存作游标。seq 可跳，只有 prev_seq 接上才推进。掉线从客户端游标重连；静默时定期查 head，弥补没有后继消息可揭示的尾帧丢失。view、owner、seq 分别表示布局、写权限与事件链，旧 owner 的已接纳事件仍然有效。

[Nginx 示例](deploy/lab16g/nginx.conf.example) 为 WS upgrade + least_conn、POST 普通 upstream，依据 [Nginx WS 文档](https://nginx.org/en/docs/http/websocket.html) 与 [upstream 文档](https://nginx.org/en/docs/http/ngx_http_upstream_module.html#least_conn)。本单未安装或启动 Nginx，测试直接连接实验 Edge。R02b 默认 `fanout.transport=redis_pubsub`，`direct` 保留作对照。Redis 连接、子频道与恢复语义见 [R02b Redis 说明](deploy/lab16g/r02b.md)。

R02 定向验证（在仓库根目录串行执行）：

```sh
go test -p 1 -race ./fanout ./room -run 'Test(Fixed|HTTP|Tail|MemoryCredit|Live|RedisChannel|FSMAtomicRollbackAndReplay)' -count=1 -timeout=90s
go test -p 1 -race -v ./edge ./client ./internal/lab ./tests/process -count=1 -timeout=90s
go vet -p 1 ./api ./config ./fanout ./room ./edge ./client ./internal/lab ./tests/process ./cmd/roomd ./cmd/edged
```

## R02b Redis

实例独立读取已提交 FSM 事件发布到房间频道，Redis 故障不改变 Raft 接纳结果。网关只为有本机观众的房间订阅；最后连接离开即关闭订阅。按目标身份分组订阅一个子频道，发布方广播到全部静态子频道；默认数量为 1。`sharded=true` 使用 SSUBSCRIBE/SPUBLISH，普通模式使用 SUBSCRIBE/PUBLISH，未启用自动 SFAR 分裂/合并。

Redis 是 at-most-once 实时通道；丢帧、断开、view 切换与静默尾继续由完整事件游标和 Replay 处理。[Redis Pub/Sub 合同](https://redis.io/docs/latest/develop/pubsub/)。计数为近似统计：`room.CounterAggregator` 本地累加点赞，周期 INCRBY；在线人数按 Edge boot 的 HSET 分量与独立到期时间求和，心跳续期。它们不参与 seq、ACK 或业务幂等。点赞入口目前是模块 API，未新增用户 HTTP/WS 点赞协议。

配置 Default 与 lab16g 规划默认都使用 redis_pubsub；完整规划仍含尚未实现的选项，`CheckCapabilities` 不会将其冒充可运行部署。R03 已接入 MySQL 默认历史库与 PostgreSQL 对照适配器，真实外部链验证状态见下文。

## R03 归档与两源回放

[运行配置与16GiB复现步骤](deploy/lab16g/r03.md)提供3 roomd、2 edged、archived及Kafka/Redis/MySQL（PG对照）接线。`cmd/archived -runtime-config <json>`运行真实外部适配器；内存fixture仅用于组件测试。真实Kafka+MySQL/PG全链为NOT_RUN；不得用fixture结果替代真实服务验收。

R04首份正确性基线与故障/负例复现：[R04运行说明](deploy/lab16g/r04.md)。真实多进程与内存归档fixture分档记录，当前执行状态见STATUS。
