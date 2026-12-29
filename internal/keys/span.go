package keys

import "bytes"

// Span is the key range [Start, End). An empty End means the end of the keyspace.
type Span struct{ Start, End []byte }

// Point returns the span holding key alone.
func Point(key []byte) Span {
	return Span{Start: key, End: append(bytes.Clone(key), 0)}
}

// Overlaps reports whether s and o have a key in common.
func (s Span) Overlaps(o Span) bool {
	return startsBeforeEnd(s, o) && startsBeforeEnd(o, s)
}

func startsBeforeEnd(s, o Span) bool {
	return len(o.End) == 0 || bytes.Compare(s.Start, o.End) < 0
}

// Contains reports whether key lies in s.
func (s Span) Contains(key []byte) bool {
	return bytes.Compare(s.Start, key) <= 0 && (len(s.End) == 0 || bytes.Compare(key, s.End) < 0)
}

// Covers reports whether every key of o lies in s. o must not be empty.
func (s Span) Covers(o Span) bool {
	return bytes.Compare(s.Start, o.Start) <= 0 &&
		(len(s.End) == 0 || len(o.End) > 0 && bytes.Compare(o.End, s.End) <= 0)
}

// Clip returns the part of s that lies in o. They must overlap.
func (s Span) Clip(o Span) Span {
	if bytes.Compare(s.Start, o.Start) < 0 {
		s.Start = o.Start
	}
	if len(s.End) == 0 || len(o.End) > 0 && bytes.Compare(o.End, s.End) < 0 {
		s.End = o.End
	}
	return s
}

// Engine returns the parts of the engine that hold what a range with these keys is
// made of: the records of transactions, and the versions of the keys.
func (s Span) Engine() [2]Span {
	records := Span{Start: []byte(txnPrefix), End: []byte(txnPrefix)}
	records.End[len(records.End)-1]++
	versions := Span{Start: []byte{0, 0xff}}
	if len(s.Start) > 0 {
		records.Start, versions.Start = txnRecords(s.Start), Escape(s.Start)
	}
	if len(s.End) > 0 {
		records.End, versions.End = txnRecords(s.End), Escape(s.End)
	}
	return [2]Span{records, versions}
}
