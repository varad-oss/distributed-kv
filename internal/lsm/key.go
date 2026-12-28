package lsm

import (
	"bytes"
	"encoding/binary"
)

// An internal key is the user key followed by an 8-byte trailer holding
// seq<<8|kind. Internal keys sort by user key ascending, then by trailer
// descending, so the newest version of a key is met first.

type kind uint8

const (
	kindDelete kind = 0
	kindSet    kind = 1

	trailerLen = 8
	maxSeq     = 1<<56 - 1
)

func appendIKey(dst, user []byte, seq uint64, k kind) []byte {
	dst = append(dst, user...)
	return binary.BigEndian.AppendUint64(dst, seq<<8|uint64(k))
}

// seekKey is the smallest internal key for user at or below seq.
func seekKey(user []byte, seq uint64) []byte {
	return appendIKey(make([]byte, 0, len(user)+trailerLen), user, seq, 0xff)
}

func userKey(ik []byte) []byte { return ik[:len(ik)-trailerLen] }

func trailer(ik []byte) uint64 { return binary.BigEndian.Uint64(ik[len(ik)-trailerLen:]) }

func seqOf(ik []byte) uint64 { return trailer(ik) >> 8 }

func kindOf(ik []byte) kind { return kind(trailer(ik)) }

func compareIKeys(a, b []byte) int {
	if c := bytes.Compare(userKey(a), userKey(b)); c != 0 {
		return c
	}
	ta, tb := trailer(a), trailer(b)
	switch {
	case ta > tb:
		return -1
	case ta < tb:
		return 1
	}
	return 0
}
