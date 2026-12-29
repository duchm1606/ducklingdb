package mvcc

import (
	"errors"
	"reflect"
	"testing"

	"github.com/duchm1606/ducklingdb/internal/storage"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

func mustPut(t *testing.T, eng storage.Engine, key string, at int64, value string, txn *TxnMeta) {
	t.Helper()
	if err := MVCCPut(eng, []byte(key), ts(at, 0), []byte(value), txn); err != nil {
		t.Fatalf("put %s@%d: %v", key, at, err)
	}
}

func wantValue(t *testing.T, eng storage.Engine, key string, at int64, opts ReadOptions, want string) {
	t.Helper()
	got, err := MVCCGet(eng, []byte(key), ts(at, 0), opts)
	if err != nil || string(got) != want {
		t.Errorf("get %s@%d = %q, %v; want %q", key, at, got, err, want)
	}
}

// A transaction that writes a key twice, with its timestamp moving in between,
// must not leave the first write behind to be taken for a committed version.
func TestRewrittenIntentLeavesNoTrace(t *testing.T) {
	txn := TxnMeta{ID: TxnID{1}}
	write := func() storage.Engine {
		eng := newTestEngine(t)
		mustPut(t, eng, "k", 5, "committed", nil)
		mustPut(t, eng, "k", 10, "first", &txn)
		mustPut(t, eng, "k", 20, "second", &txn)
		return eng
	}

	eng := write()
	if _, err := MVCCResolveWriteIntent(eng, []byte("k"), txn.ID, TxnAborted, hlc.Timestamp{}); err != nil {
		t.Fatal(err)
	}
	wantValue(t, eng, "k", 30, ReadOptions{}, "committed")

	eng = write()
	if _, err := MVCCResolveWriteIntent(eng, []byte("k"), txn.ID, TxnCommitted, ts(20, 0)); err != nil {
		t.Fatal(err)
	}
	wantValue(t, eng, "k", 15, ReadOptions{}, "committed")
	wantValue(t, eng, "k", 20, ReadOptions{}, "second")
}

func TestTransactionReadsItsOwnPushedWrite(t *testing.T) {
	eng := newTestEngine(t)
	txn := TxnMeta{ID: TxnID{1}}
	mustPut(t, eng, "k", 5, "old", nil)
	mustPut(t, eng, "k", 20, "mine", &txn)

	opts := ReadOptions{Txn: &txn.ID}
	wantValue(t, eng, "k", 10, opts, "mine")
	kvs, _, err := MVCCScan(eng, []byte("a"), []byte("z"), ts(10, 0), opts)
	if err != nil || len(kvs) != 1 || string(kvs[0].Value) != "mine" {
		t.Errorf("scan = %v, %v; want the transaction's own write", kvs, err)
	}
}

// Once an intent has been pushed past a reader, its owner must not drag it back.
func TestOwnWriteDoesNotUndoAPush(t *testing.T) {
	eng := newTestEngine(t)
	txn := TxnMeta{ID: TxnID{1}}
	mustPut(t, eng, "k", 5, "old", nil)
	mustPut(t, eng, "k", 10, "first", &txn)
	if err := MVCCPushIntent(eng, []byte("k"), txn.ID, ts(50, 0)); err != nil {
		t.Fatal(err)
	}
	mustPut(t, eng, "k", 10, "second", &txn)
	wantValue(t, eng, "k", 49, ReadOptions{}, "old")
}

func TestDelayedDuplicateDoesNotOverwriteLaterWrite(t *testing.T) {
	eng := newTestEngine(t)
	id := TxnID{1}
	mustPut(t, eng, "k", 10, "first", &TxnMeta{ID: id, Seq: 1})
	mustPut(t, eng, "k", 10, "second", &TxnMeta{ID: id, Seq: 2})
	mustPut(t, eng, "k", 10, "first", &TxnMeta{ID: id, Seq: 1})
	wantValue(t, eng, "k", 10, ReadOptions{Txn: &id}, "second")
}

// The newest version being beyond the window says nothing about the ones inside.
func TestUncertaintyLooksBelowTheNewestVersion(t *testing.T) {
	eng := newTestEngine(t)
	mustPut(t, eng, "k", 5, "old", nil)
	mustPut(t, eng, "k", 12, "uncertain", nil)
	mustPut(t, eng, "k", 100, "future", nil)

	check := func(err error) {
		t.Helper()
		var unc *UncertaintyError
		if !errors.As(err, &unc) || unc.ExistingTimestamp != ts(12, 0) {
			t.Errorf("got %v, want an UncertaintyError for the version at 12", err)
		}
	}
	opts := ReadOptions{MaxTimestamp: ts(15, 0)}
	_, err := MVCCGet(eng, []byte("k"), ts(10, 0), opts)
	check(err)
	_, _, err = MVCCScan(eng, []byte("a"), []byte("z"), ts(10, 0), opts)
	check(err)
	wantValue(t, eng, "k", 10, ReadOptions{MaxTimestamp: ts(11, 0)}, "old")
	wantValue(t, eng, "k", 10, ReadOptions{}, "old")
}

// An intent in the window may belong to a transaction that has already told its
// client it committed, so it has to be looked into rather than skipped.
func TestIntentInUncertaintyWindowIsAConflict(t *testing.T) {
	eng := newTestEngine(t)
	mustPut(t, eng, "k", 5, "old", nil)
	mustPut(t, eng, "k", 12, "pending", &TxnMeta{ID: TxnID{1}})
	if _, err := MVCCGet(eng, []byte("k"), ts(10, 0), ReadOptions{MaxTimestamp: ts(15, 0)}); !errors.Is(err, ErrWriteIntent) {
		t.Errorf("got %v, want a write intent error", err)
	}
	wantValue(t, eng, "k", 10, ReadOptions{MaxTimestamp: ts(11, 0)}, "old")
}

func TestScanReportsEveryIntent(t *testing.T) {
	eng := newTestEngine(t)
	owner := TxnMeta{ID: TxnID{1}, Priority: 9, ActiveSince: ts(3, 0), Seq: 2}
	mustPut(t, eng, "a", 5, "v", nil)
	mustPut(t, eng, "b", 10, "v", &owner)
	mustPut(t, eng, "c", 11, "v", &owner)
	mustPut(t, eng, "d", 99, "v", &owner) // above the read: not in the way

	_, _, err := MVCCScan(eng, []byte("a"), nil, ts(20, 0), ReadOptions{})
	var conflict *WriteIntentError
	if !errors.As(err, &conflict) || len(conflict.Intents) != 2 {
		t.Fatalf("got %v, want the intents on b and c", err)
	}
	if got := conflict.Intents[1]; string(got.Key) != "c" || !reflect.DeepEqual(got.Txn, owner) || got.Timestamp != ts(11, 0) {
		t.Errorf("second intent = %+v", got)
	}
}

func TestScanStopsAtMaxKeys(t *testing.T) {
	eng := newTestEngine(t)
	for _, k := range []string{"a", "b", "c"} {
		mustPut(t, eng, k, 5, "v", nil)
	}
	kvs, _, err := MVCCScan(eng, []byte("a"), nil, ts(20, 0), ReadOptions{MaxKeys: 2})
	if err != nil || len(kvs) != 2 || string(kvs[1].Key) != "b" {
		t.Errorf("got %v, %v; want a and b", kvs, err)
	}
}

func TestMVCCChanged(t *testing.T) {
	eng := newTestEngine(t)
	me := TxnMeta{ID: TxnID{1}}
	mustPut(t, eng, "old", 5, "v", nil)
	mustPut(t, eng, "new", 15, "v", nil)
	mustPut(t, eng, "deleted", 5, "v", nil)
	if err := MVCCDelete(eng, []byte("deleted"), ts(15, 0), nil); err != nil {
		t.Fatal(err)
	}
	mustPut(t, eng, "later", 5, "v", nil)
	mustPut(t, eng, "later", 30, "v", nil)
	mustPut(t, eng, "mine", 5, "v", nil)
	mustPut(t, eng, "mine", 12, "v", &me)
	mustPut(t, eng, "overtaken", 11, "v", nil) // committed after our read at 10...
	mustPut(t, eng, "overtaken", 12, "v", &me) // ...and then hidden by our write
	mustPut(t, eng, "theirs", 12, "v", &TxnMeta{ID: TxnID{2}})

	for _, tc := range []struct {
		key      string
		changed  bool
		conflict bool
	}{
		{"absent", false, false},
		{"old", false, false},
		{"new", true, false},
		{"deleted", true, false},
		{"later", false, false},
		{"mine", false, false},
		{"overtaken", true, false},
		{"theirs", false, true},
	} {
		changed, err := MVCCChanged(eng, []byte(tc.key), []byte(tc.key+"\x00"), ts(10, 0), ts(20, 0), &me.ID)
		if changed != tc.changed || errors.Is(err, ErrWriteIntent) != tc.conflict {
			t.Errorf("%s: changed=%v err=%v, want changed=%v conflict=%v", tc.key, changed, err, tc.changed, tc.conflict)
		}
	}
	if changed, _ := MVCCChanged(eng, []byte("a"), nil, ts(10, 0), ts(20, 0), &me.ID); !changed {
		t.Error("a span containing changed keys was reported unchanged")
	}
}
