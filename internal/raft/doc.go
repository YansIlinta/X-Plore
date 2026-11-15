// Package raft 实现固定成员的手写 Raft、WAL、快照与单线程 Runtime。
//
// Node、log、Storage、快照、Runtime 及定向故障测试选择性移植自
// X-Plore reliable-v2 的 danmu/distributed/internal/raft，源提交为
// 806470b26d3f3c41fbf7079fcd647b2925d28d73；未引入其 Logic/Job/Comet 结构。
// 传输改为标准库 HTTP/JSON，剥离旧 pb/gRPC 依赖；确定性模型默认
// 8 个 seed、每个 200 次故障操作，环境变量可指定复现范围。
//
// Node 不执行 IO。Runtime 先将 Ready 同步到 WAL，再发送消息、顺序 Apply，
// 本地 Propose 仅在多数复制并完成 Apply 后返回。业务 key 去重与 view
// 由房间 FSM 负责，并通过 Snapshot/Restore 回调进入同一个快照检查点。
package raft
