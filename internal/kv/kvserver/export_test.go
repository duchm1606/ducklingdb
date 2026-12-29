package kvserver

const PushDelay = pushDelay

func RaftPrefix(rangeID int64) []byte { return raftPrefix(rangeID) }
