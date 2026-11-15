package room

// CommittedChanges 必须在 ListCommitted 前取得；通知仅唤醒索引扫描，不复制正文到无界队列。
func (f *FSM) CommittedChanges() <-chan struct{} {
	f.notifyMu.Lock()
	defer f.notifyMu.Unlock()
	return f.committed
}
