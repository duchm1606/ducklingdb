package mvcc

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

// MVCC key layout:
//
//	<escaped raw key> 0x00 0x01                                  — metadata
//	<escaped raw key> 0x00 0x01 <wall_time_desc:8> <logical_desc:4> — one version
//
// Every 0x00 in the raw key is escaped as 0x00 0xff. So the terminator cannot occur
// inside the key, and encoded keys sort exactly like raw ones: where one key ends and
// another goes on, 0x00 0x01 sorts before both 0x00 0xff and any other byte. No key,
// whatever it contains, can end up among the versions of another.
//
// Timestamps are bit-complemented, so that newer versions of a key come before older
// ones, and Seek(Encode(key, T)) finds the newest version not above T.

const (
	escapeByte     = 0x00
	escapedZero    = 0xff
	terminatorByte = 0x01

	// tsSize is the size of an encoded timestamp: 8 for WallTime, 4 for Logical.
	tsSize = 12
)

// MVCCKey is a raw key + HLC timestamp. The zero Timestamp represents an
// "inline" key (metadata or untimed value).
type MVCCKey struct {
	Key       []byte
	Timestamp hlc.Timestamp
}

// Encode serializes k. An inline key (zero timestamp) is encoded as metadata.
func Encode(k MVCCKey) []byte {
	out := encodeKey(k.Key, tsSize)
	if k.Timestamp.IsEmpty() {
		return out
	}
	n := len(out)
	out = out[:n+tsSize]
	encodeTimestampDesc(out[n:], k.Timestamp)
	return out
}

// EncodeMeta returns the engine key of the metadata for a raw key. It sorts before
// all versions of the key.
func EncodeMeta(key []byte) []byte { return encodeKey(key, 0) }

// encodeKey escapes and terminates key, leaving room for extra more bytes.
func encodeKey(key []byte, extra int) []byte {
	out := make([]byte, 0, len(key)+bytes.Count(key, []byte{escapeByte})+2+extra)
	for _, b := range key {
		out = append(out, b)
		if b == escapeByte {
			out = append(out, escapedZero)
		}
	}
	return append(out, escapeByte, terminatorByte)
}

// Decode parses an encoded MVCC key. Returns the raw key, timestamp, and
// whether the key was a versioned entry (true) or metadata (false).
func Decode(encoded []byte) (MVCCKey, bool, error) {
	key := make([]byte, 0, len(encoded))
	for i := 0; i < len(encoded); i++ {
		if encoded[i] != escapeByte {
			key = append(key, encoded[i])
			continue
		}
		i++
		if i == len(encoded) {
			break
		}
		switch encoded[i] {
		case escapedZero:
			key = append(key, 0)
		case terminatorByte:
			switch suffix := encoded[i+1:]; len(suffix) {
			case 0:
				return MVCCKey{Key: key}, false, nil
			case tsSize:
				return MVCCKey{Key: key, Timestamp: decodeTimestampDesc(suffix)}, true, nil
			default:
				return MVCCKey{}, false, fmt.Errorf("mvcc: key %q has a suffix of %d bytes", encoded, len(suffix))
			}
		default:
			return MVCCKey{}, false, fmt.Errorf("mvcc: key %q has an invalid escape at %d", encoded, i)
		}
	}
	return MVCCKey{}, false, fmt.Errorf("mvcc: key %q has no terminator", encoded)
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
