// Package edge 提供认证 HTTP 上行、WS 单写者和按已提交 prev 链恢复的有界订阅。
// 每个实例代表一个明确的 Edge Target/lane；同房共享 live 流与编码批。
package edge
