# X-Plore

X-Plore 是重新设计的重写版，不再采用 goim 式 Comet/Logic/Job 结构。旧版本将保留在 GitHub 历史分支；首次覆盖发布前计划将旧 main 保留为 `legacy-goim`，本次改名不执行发布或创建该分支。

面向可靠实时房间：发送者获得可恢复的接纳结果，观众按房间顺序展示与断线补拉，历史异步物化。先实现完整框架并验证，再做区块消融；不以性能超过其他框架为交付前提。

## 权威设计与范围

已批准设计涵盖接纳与事件合同、数据流与失败边界、核心接口及 R00–R11 工单依赖，另有 SFAR 算法、适配器与实验约束、资产来源记录。原始设计材料由项目维护者在仓库外保管；本文件与 [api](api/) 提供随仓库交付的设计及协议入口。

R00 交付协议、接口、内存假实现、配置检查与目录骨架。R01 增加手写 Raft/WAL、bbolt 房间 FSM、单组接纳和共识 view。R02 装配 loopback roomd/edged，已提交流经 HTTP/2 直接扇出到网关，再由 WebSocket 下行；HTTP POST 上行、固定目标环/手动分组、客户端完整游标与磁盘 Replay 已实现。R02b 增加默认 Redis Pub/Sub（可 sharded）、静态多子频道预留、Redis CounterStore 和本地计数聚合。R03 已接入Kafka异步归档、MySQL默认/PG对照与跨存储Replay；真实外部全链待16GiB环境验证；配置能力通过不等于生产部署完成。

## 不变量

- 每房固定归属一个 Raft 组；首次 Accept 的应用顺序决定 seq，允许跳号，按 prev_seq 补链。无跨房全序。
- `ACK_ACCEPTED` 只在正文、原 key 结果经多数持久化并 commit/apply 后产生；超时为 `UNKNOWN`。业务 key 为 `(room, uid, scope, client_msg_id)`；同 key 同原文重试返回原结果，异文冲突。
- 事件含 room、seq、prev_seq、group_id、accepted_index、owner_epoch、accept_view_epoch、key、original_hash、payload_hash、body、accepted_at。JSON 的所有 64 位整数为十进制字符串；accepted_at 为 Unix 毫秒。旧 owner 的已接纳事件不能被下游丢弃。
- accepted、published、archive_visible、displayed 是不同事实；不把 queued 当 displayed，不跨 group/source 比较 index/token，不把 seq 差当消息数。
- 实时流只读已提交事件；丢失与慢消费者由 Replay 恢复。Kafka 仅异步归档，归档失败不撤销既有 ACK。正文 GC 不在 R00。
- 归档同事务维护三唯一键、prev 可见链与来源 checkpoint；来源位点不泄漏具体 Kafka/数据库客户端。

## 协议与接口入口

[api](api/) 是唯一 wire 合同：内部 protobuf/gRPC 定义和外部 WS JSON schema；Go 业务类型与 schema 对齐。R00 不生成 gRPC 客户端/服务端代码，也不启动网络 listener。

| 包 | 职责 |
| --- | --- |
| archive | Kafka EventLog、MySQL/PG事务HistoryStore、Exporter/Worker、两源Replay与组件工装 |
| fanout | LiveTransport、Planner；规划无权分配 seq 或提交 view |
| room | 持久房间 FSM、Authority、房间索引与 view；RecentCache、CounterStore 仍非接纳真源 |
| config | 配置 schema、能力清单、结构与实现能力校验 |
| internal/raft | 手写固定成员共识、CRC WAL、快照、Runtime 和实验 HTTP/JSON 传输 |
| edge、client | 分桶订阅表、单写者与有界队列、共享合包、HTTP/WS上行、补链与完整展示游标 |
| internal/lab、cmd | 受控 roomd/edged 实验装配；archived支持真实归档运行配置；relayd仍显式UNSUPPORTED |
| tests、deploy/lab16g | 五进程 direct/Redis 对照验收、实验配置与 Nginx 示例 |

实时默认 `redis_pubsub`，`direct` 为 HTTP/2 对照，不做独立 relayd/多级 relay 树。实例异步读取已提交事件后 PUBLISH；网关订阅只随本机观众生命周期存在。R00 `RedisChannel(environment, room, shard)` 是频道命名唯一入口：默认 1 个子频道，静态配置多个时每个网关目标选其中一个，发布到全部子频道。sharded 模式使用 SSUBSCRIBE/SPUBLISH，预留后续 SFAR 布局；自动热度/在线移动布局尚未实现。Pub/Sub 的 at-most-once 语义与服务器缓冲超限断开由现有 prev 链、head 轮询与 Replay 补齐。[Redis 官方合同](https://redis.io/docs/latest/develop/pubsub/)。

Redis CounterStore 提供点赞 INCRBY 和在线 HSET 分量；CounterAggregator 本地聚合、周期 flush 与在线心跳，独立分量过期不会被其他活 Edge 续期。Edge 进退房更新本地分量；崩溃依赖 TTL。点赞目前提供模块 API，不新增用户协议。统计近似、最终一致，不参与 seq、业务 ACK 或幂等；Redis 断电丢计数与失败增量不自动重试是该统计边界，异步持久化和 HLL 为后续项。

## 配置、来源与验收

合法但未实现的 adapter/组合返回 `UNSUPPORTED`，非法配置返回 `INVALID_CONFIG`。memory 档显式标注 fake；不隐式回退。历史库已确定默认 MySQL（InnoDB）、PostgreSQL 对照；HistoryStore 接口保持中立。SFAR 自动热度/拓扑收益尚未实现或测量；固定目标分组不宣称有性能收益。配置开关存在不等于算法完成。

[source-assets.json](source-assets.json) 逐文件记录 X-Plore 源 HEAD、Git blob SHA、工作树 SHA256 和实际移植状态。R01 在源 hash 核对后选择性移植；未采用的候选和后续 R03 资产保留标记，321 未提交内容不能当已验收资产。

当前验证证据见 [STATUS.md](STATUS.md)。构建/测试在验证环境串行执行，方法见 [README.md](README.md)。本单基线为 main/a837050；本单禁止 commit/push，未提交工作区即交付。

R03进程、固定分区/静态generation、字节边界与分档验证见 [归档运行说明](deploy/lab16g/r03.md)。Kafka确认不授权GC；正文仍受每组4096事件/8MiB限制。

R04 使用同一确定性原ID请求集分别核对真实Redis/Raft多进程与内存归档fixture，故障及负例入口见 [正确性基线](deploy/lab16g/r04.md)。两档不拼成真实Kafka/SQL全链结论；实际结果以STATUS为准。
