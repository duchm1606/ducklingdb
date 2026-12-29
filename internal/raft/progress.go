package raft

import (
	"errors"
	"slices"
)

// maxAppendBytes is about how much one MsgApp carries, unless a single entry is larger.
const maxAppendBytes = 1 << 20

// progress is what a leader knows about another member, and what it has sent to it.
type progress struct {
	match uint64 // up to here its log is known to agree with ours
	next  uint64 // the first entry to send

	// probing is set while it is not known where the member's log ends. Then there is
	// only one message under way at a time, as the answer decides what to send next. In
	// between the member is paused. A heartbeat that it answers ends that too, as the
	// message may have been lost.
	//
	// Otherwise next runs ahead of match, on the assumption that all messages arrive.
	probing bool
	paused  bool

	snapshot uint64 // index of the snapshot that is under way; 0 if there is none

	active    bool   // heard from since the last check for a quorum
	readAcked uint64 // the newest ReadSeq it has echoed, which vouches for all before
}

// startProgress begins to track all other members that are not tracked yet.
func (rn *RawNode) startProgress() (added []uint64) {
	if rn.progress == nil {
		rn.progress = make(map[uint64]*progress)
	}
	for id := range rn.members.all() {
		if id != rn.id && rn.progress[id] == nil {
			pr := &progress{active: true}
			rn.probe(pr)
			rn.progress[id] = pr
			added = append(added, id)
		}
	}
	return added
}

// probe begins to find out where a member's log ends. If nothing is known about it, the
// first question is whether it has everything. The answer tells how much it has.
func (rn *RawNode) probe(pr *progress) {
	pr.probing, pr.paused = true, false
	pr.next = rn.log.lastIndex() + 1
	if pr.match > 0 {
		pr.next = pr.match + 1
	}
}

// bcastAppend sends every member the entries that it needs next.
func (rn *RawNode) bcastAppend() {
	for id := range rn.progress {
		rn.sendAppend(id)
	}
}

// sendAppend sends a member the entries that it needs next, if this is the time to do
// so. The message is sent even if there are none, as it is also a question: whether the
// member has everything before.
func (rn *RawNode) sendAppend(to uint64) {
	pr := rn.progress[to]
	if pr.paused || pr.snapshot != 0 {
		return
	}
	prevTerm, err := rn.log.term(pr.next - 1)
	var entries []Entry
	if err == nil {
		entries, err = rn.log.entries(pr.next, rn.log.lastIndex()+1, maxAppendBytes)
	}
	if errors.Is(err, ErrCompacted) {
		// Until there is a snapshot for it, keep asking. It may get the state another way.
		rn.probe(pr)
		pr.paused = true
		rn.needSnapshot = append(rn.needSnapshot, to)
		return
	}
	if err != nil {
		rn.fail(err)
		return
	}
	rn.send(Message{
		Type:    MsgApp,
		To:      to,
		Term:    rn.term,
		Index:   pr.next - 1,
		LogTerm: prevTerm,
		Entries: entries,
		Commit:  rn.log.committed,
	})
	if pr.probing {
		pr.paused = true
	} else {
		pr.next += uint64(len(entries))
	}
}

// handleAppResp learns from the answer to a MsgApp or MsgSnap how far a member is.
func (rn *RawNode) handleAppResp(pr *progress, m Message) {
	pr.active = true
	if m.Reject {
		// m.Index is the entry that the member lacks or has with another term. If it is
		// not what we asked about last, then we have moved on since.
		if m.Index <= pr.match || pr.probing && m.Index != pr.next-1 {
			return
		}
		// The hint skips to the end of a log that is just short.
		pr.next = max(min(m.Index, m.RejectHint+1), pr.match+1)
		pr.probing, pr.paused = true, false
		rn.sendAppend(m.From)
		return
	}

	pr.match = max(pr.match, m.Index)
	if pr.probing {
		pr.next = pr.match + 1
		pr.probing, pr.paused = false, false
	}
	pr.next = max(pr.next, pr.match+1)
	rn.maybeAdvanceCommit()
	if pr.next <= rn.log.lastIndex() {
		rn.sendAppend(m.From)
	}
	rn.maybeHandOver()
}

// StartSnapshot is how the host reacts to Ready.NeedSnapshot, after Advance. It returns
// a message to be sent together with the state machine as it is now. The host may also
// ignore the need, and will be asked again.
//
// Until SnapshotSent, the member gets nothing else. ok is false if it needs no snapshot
// any more.
func (rn *RawNode) StartSnapshot(to uint64) (m Message, ok bool) {
	pr := rn.progress[to]
	if pr == nil || pr.snapshot != 0 {
		return Message{}, false
	}
	term, err := rn.log.term(rn.log.applied)
	if err != nil {
		rn.fail(err)
		return Message{}, false
	}
	pr.snapshot = rn.log.applied
	return Message{
		Type:     MsgSnap,
		From:     rn.id,
		To:       to,
		Term:     rn.term,
		Snapshot: SnapshotMetadata{Index: rn.log.applied, Term: term},
	}, true
}

// SnapshotSent says what has become of the message m, returned by StartSnapshot:
// whether the member has installed the snapshot. If not, it will be tried again.
func (rn *RawNode) SnapshotSent(m Message, installed bool) {
	pr := rn.progress[m.To]
	if pr == nil || rn.term != m.Term || pr.snapshot != m.Snapshot.Index {
		return
	}
	pr.snapshot = 0
	rn.probe(pr)
	if installed {
		pr.next = max(pr.match, m.Snapshot.Index) + 1
		rn.sendAppend(m.To)
	} else {
		pr.paused = true // until it answers a heartbeat
	}
}

// CompactableIndex returns up to where the log may be discarded. That is what has been
// applied, except that a member which is getting a snapshot needs what follows on it.
// All other members who lack a discarded entry will have to get a snapshot, so the
// caller should keep some more.
func (rn *RawNode) CompactableIndex() uint64 {
	index := rn.log.applied
	for _, pr := range rn.progress {
		if pr.snapshot != 0 {
			index = min(index, pr.snapshot)
		}
	}
	return index
}

// maybeAdvanceCommit commits what a quorum has.
func (rn *RawNode) maybeAdvanceCommit() {
	var matches []uint64
	for _, id := range rn.members.Voters {
		if id == rn.id {
			matches = append(matches, rn.log.lastIndex())
		} else {
			matches = append(matches, rn.progress[id].match)
		}
	}
	slices.Sort(matches)
	index := matches[(len(matches)-1)/2]
	if index <= rn.log.committed {
		return
	}
	// An entry of an earlier term is not safe on a quorum, only once one of ours follows
	// it (Raft §5.4.2).
	term, err := rn.log.term(index)
	if err != nil {
		rn.fail(err)
	} else if term == rn.term {
		rn.log.commitTo(index)
	}
}

// checkQuorumActive steps down if less than a quorum has been heard from since the last
// call. We may then be cut off from a majority that wants to elect another leader.
func (rn *RawNode) checkQuorumActive() {
	rn.successor = none // it has had its chance
	if !rn.members.quorum(func(id uint64) bool { return id == rn.id || rn.progress[id].active }) {
		rn.becomeFollower(rn.term, none)
		return
	}
	for _, pr := range rn.progress {
		if !pr.active {
			// Do not send it everything we get to replicate until it answers.
			rn.probe(pr)
			pr.paused = true
		}
		pr.active = false
	}
}

// confirmReads releases, in order, every pending read a quorum has vouched for.
func (rn *RawNode) confirmReads() {
	for len(rn.pendingReads) > 0 {
		seq := rn.pendingReads[0].Seq
		if !rn.members.quorum(func(id uint64) bool { return id == rn.id || rn.progress[id].readAcked >= seq }) {
			return
		}
		rn.readStates = append(rn.readStates, rn.pendingReads[0])
		rn.pendingReads = rn.pendingReads[1:]
	}
}
