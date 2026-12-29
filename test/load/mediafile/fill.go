package mediafile

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// The formats have places for data that a phone skips. A small file gets as large
// as a real one there, and what people see stays the same.

var errOriginal = errors.New("the original has another form")

// insert puts pieces of noise into data at a place. Together with their frames
// they have at most extra bytes, and each has at most most.
func insert(data []byte, at, extra, frame, most int, seed uint64, piece func(out, body []byte) []byte) []byte {
	out := make([]byte, 0, len(data)+extra)
	out = append(out, data[:at]...)
	body := noise(seed, extra)
	for extra > frame {
		n := min(extra-frame, most)
		out = piece(out, body[:n])
		body, extra = body[n:], extra-frame-n
	}
	return append(out, data[at:]...)
}

// fillJPEG adds comments behind the first segment, which must stay the first.
func fillJPEG(data []byte, extra int, seed uint64) ([]byte, error) {
	if len(data) < 6 || data[0] != 0xff || data[1] != 0xd8 || data[2] != 0xff {
		return nil, errOriginal
	}
	at := 4 + int(binary.BigEndian.Uint16(data[4:]))
	if at > len(data) {
		return nil, errOriginal
	}
	return insert(data, at, extra, 4, 0xffff-2, seed, func(out, body []byte) []byte {
		out = binary.BigEndian.AppendUint16(append(out, 0xff, 0xfe), uint16(len(body)+2))
		return append(out, body...)
	}), nil
}

const (
	pngFrame = 12     // length, type and checksum of a chunk
	pngFill  = "fiLl" // the case of the letters says: not needed, private, may be copied
)

// fillPNG adds chunks before the last one.
func fillPNG(data []byte, extra int, seed uint64) ([]byte, error) {
	at := len(data) - pngFrame
	if at < 0 || string(data[at+4:at+8]) != "IEND" {
		return nil, errOriginal
	}
	return insert(data, at, extra, pngFrame, 1<<20, seed, func(out, body []byte) []byte {
		out = binary.BigEndian.AppendUint32(out, uint32(len(body)))
		from := len(out)
		out = append(append(out, pngFill...), body...)
		return binary.BigEndian.AppendUint32(out, crc32.ChecksumIEEE(out[from:]))
	}), nil
}

// fillWebP adds a chunk at the end. Only the extended form may have one, so a file
// in the simple form becomes extended.
func fillWebP(data []byte, extra int, seed uint64) ([]byte, error) {
	const head, frame = 12, 8
	if len(data) < head+frame+10 || string(data[:4]) != "RIFF" || string(data[8:head]) != "WEBP" {
		return nil, errOriginal
	}
	if string(data[head:head+4]) == "VP8 " {
		size := data[head+frame+6:] // behind the head of the frame: 14 bits for each side
		width, height := binary.LittleEndian.Uint16(size)&0x3fff-1, binary.LittleEndian.Uint16(size[2:])&0x3fff-1
		extended := []byte{'V', 'P', '8', 'X', 10, 0, 0, 0, 0, 0, 0, 0, byte(width), byte(width >> 8), 0, byte(height), byte(height >> 8), 0}
		data = bytes.Join([][]byte{data[:head], extended, data[head:]}, nil)
		extra -= len(extended)
	}
	if string(data[head:head+4]) != "VP8X" {
		return nil, errOriginal
	}
	extra &^= 1 // chunks have even lengths
	out := insert(data, len(data), extra, frame, extra, seed, func(out, body []byte) []byte {
		return append(binary.LittleEndian.AppendUint32(append(out, "FILL"...), uint32(len(body))), body...)
	})
	binary.LittleEndian.PutUint32(out[4:], uint32(len(out)-8))
	return out, nil
}

// fillGIF adds a comment before the last byte.
func fillGIF(data []byte, extra int, seed uint64) ([]byte, error) {
	last := len(data) - 1
	if last < 0 || data[last] != 0x3b {
		return nil, errOriginal
	}
	start := append(bytes.Clone(data[:last]), 0x21, 0xfe) // a comment, in blocks until an empty one
	out := insert(start, len(start), extra-3, 1, 0xff, seed, func(out, body []byte) []byte {
		return append(append(out, byte(len(body))), body...)
	})
	return append(out, 0, 0x3b), nil
}

// fillMP4 adds free boxes at the end, so all places of samples stay right.
func fillMP4(data []byte, extra int, seed uint64) ([]byte, error) {
	return insert(data, len(data), extra, 8, 4<<20, seed, func(out, body []byte) []byte {
		return append(append(binary.BigEndian.AppendUint32(out, uint32(len(body)+8)), "free"...), body...)
	}), nil
}
