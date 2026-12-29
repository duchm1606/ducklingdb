package kvserver

import (
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
)

func raftMessageToProto(m raft.Message) *pb.RaftMessage {
	entries := make([]*pb.RaftEntry, len(m.Entries))
	for i, e := range m.Entries {
		entries[i] = &pb.RaftEntry{Term: e.Term, Index: e.Index, Data: e.Data}
	}
	pm := &pb.RaftMessage{
		From: m.From, To: m.To, Term: m.Term,
		LogTerm: m.LogTerm, Index: m.Index, Commit: m.Commit,
		Type: uint32(m.Type), Reject: m.Reject, RejectHint: m.RejectHint,
		Entries: entries, ReadSeq: m.ReadSeq, Transfer: m.Transfer,
	}
	if !m.Snapshot.IsEmpty() {
		pm.Snapshot = &pb.RaftSnapshotMetadata{Index: m.Snapshot.Index, Term: m.Snapshot.Term}
	}
	return pm
}

func raftMessageFromProto(m *pb.RaftMessage) raft.Message {
	entries := make([]raft.Entry, len(m.Entries))
	for i, e := range m.Entries {
		entries[i] = raft.Entry{Term: e.Term, Index: e.Index, Data: e.Data}
	}
	return raft.Message{
		From: m.From, To: m.To, Term: m.Term,
		LogTerm: m.LogTerm, Index: m.Index, Commit: m.Commit,
		Type: raft.MessageType(m.Type), Reject: m.Reject, RejectHint: m.RejectHint,
		Entries: entries, ReadSeq: m.ReadSeq, Transfer: m.Transfer,
		Snapshot: raft.SnapshotMetadata{Index: m.Snapshot.GetIndex(), Term: m.Snapshot.GetTerm()},
	}
}
