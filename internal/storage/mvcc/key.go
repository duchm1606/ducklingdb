package mvcc

import (
	"encoding/binary"
	"fmt"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

// MVCC key layout:
//
//	<escaped raw key>                                     — metadata
//	<escaped raw key> <wall_time_desc:8> <logical_desc:4> — one version
//
// See keys.Escape for how that keeps the versions of different keys apart, whatever the
// keys contain.
//
// Timestamps are bit-complemented, so that newer versions of a key come before older
// ones, and Seek(Encode(key, T)) finds the newest version not above T.

// tsSize is the size of an encoded timestamp: 8 for WallTime, 4 for Logical.
const tsSize = 12

// MVCCKey is a raw key and the timestamp of one of its versions.
type MVCCKey struct {
	Key       []byte
	Timestamp hlc.Timestamp
}

// Encode returns the engine key of a version.
func Encode(k MVCCKey) []byte {
	out := keys.Escape(k.Key)
	n := len(out)
	out = append(out, make([]byte, tsSize)...)
	encodeTimestampDesc(out[n:], k.Timestamp)
	return out
}

// EncodeMeta returns the engine key of the metadata for a raw key. It sorts before
// all versions of the key.
func EncodeMeta(key []byte) []byte { return keys.Escape(key) }

// Decode parses an engine key. It returns whether the key is that of a version (true)
// or of metadata (false).
func Decode(encoded []byte) (MVCCKey, bool, error) {
	key, suffix, ok := keys.Unescape(encoded)
	switch {
	case !ok:
		return MVCCKey{}, false, fmt.Errorf("mvcc: %q is not an escaped key", encoded)
	case len(suffix) == 0:
		return MVCCKey{Key: key}, false, nil
	case len(suffix) == tsSize:
		return MVCCKey{Key: key, Timestamp: decodeTimestampDesc(suffix)}, true, nil
	default:
		return MVCCKey{}, false, fmt.Errorf("mvcc: key %q has a suffix of %d bytes", encoded, len(suffix))
	}
}

// encodeTimestampDesc writes ts into dst (length must be 12) with each byte
// bit-complemented so that larger timestamps encode to smaller byte sequences.
func encodeTimestampDesc(dst []byte, ts hlc.Timestamp) {
	// Wall time: uint64 big-endian, then bitwise complement.
	binary.BigEndian.PutUint64(dst[0:8], uint64(ts.WallTime))
	for i := 0; i < 8; i++ {
		dst[i] = ^dst[i]
	}
	// Logical: int32 big-endian, then bitwise complement.
	binary.BigEndian.PutUint32(dst[8:12], uint32(ts.Logical))
	for i := 8; i < 12; i++ {
		dst[i] = ^dst[i]
	}
}

// decodeTimestampDesc reverses encodeTimestampDesc. src must be exactly 12 bytes.
func decodeTimestampDesc(src []byte) hlc.Timestamp {
	wall := make([]byte, 8)
	for i := 0; i < 8; i++ {
		wall[i] = ^src[i]
	}
	logical := make([]byte, 4)
	for i := 0; i < 4; i++ {
		logical[i] = ^src[8+i]
	}
	return hlc.Timestamp{
		WallTime: int64(binary.BigEndian.Uint64(wall)),
		Logical:  int32(binary.BigEndian.Uint32(logical)),
	}
}
