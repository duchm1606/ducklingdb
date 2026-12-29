package txncoord

var IsRetry = isRetry

func (t *Txn) SetPriority(p int32) { t.meta.Priority = p }

// WaitForCleanup waits until all transactions that have ended have cleaned up.
func (db *DB) WaitForCleanup() { db.cleanup.Wait() }
