package mediafile

import (
	"encoding/binary"
	"errors"
	"fmt"
)

var errBox = errors.New("a box is cut")

type box struct {
	kind  string
	start int // of the body, in the file
	body  []byte
}

// boxes cuts data into boxes, which must fill it exactly. from is its place in the
// file.
func boxes(data []byte, from int) (list []box, err error) {
	for at := 0; at < len(data); {
		rest := data[at:]
		if len(rest) < 8 {
			return nil, errBox
		}
		head, size := 8, uint64(binary.BigEndian.Uint32(rest))
		if size == 1 {
			if len(rest) < 16 {
				return nil, errBox
			}
			head, size = 16, binary.BigEndian.Uint64(rest[8:])
		}
		if size < uint64(head) || size > uint64(len(rest)) {
			return nil, errBox
		}
		list = append(list, box{string(rest[4:8]), from + at + head, rest[head:size]})
		at += int(size)
	}
	return list, nil
}

// inside finds the first box at the end of a path.
func (b box) inside(path ...string) (box, error) {
	for _, kind := range path {
		list, err := boxes(b.body, b.start)
		if err != nil {
			return box{}, err
		}
		found := false
		for _, inner := range list {
			if inner.kind == kind {
				b, found = inner, true
				break
			}
		}
		if !found {
			return box{}, fmt.Errorf("there is no %s", kind)
		}
	}
	return b, nil
}

// checkMP4 looks whether every picture and every piece of sound is where the tables
// say, and whether the pictures are whole.
func checkMP4(data []byte) error {
	list, err := boxes(data, 0)
	if err != nil {
		return err
	}
	if len(list) == 0 || list[0].kind != "ftyp" {
		return errors.New("it is no MP4")
	}
	var movie box
	var media []box
	for _, b := range list {
		switch b.kind {
		case "moov":
			movie = b
		case "mdat":
			media = append(media, b)
		}
	}
	tracks, err := boxes(movie.body, movie.start)
	if err != nil {
		return err
	}
	pictures := 0
	for _, t := range tracks {
		if t.kind != "trak" {
			continue
		}
		samples, video, err := track(t)
		if err != nil {
			return err
		}
		for _, s := range samples {
			if !within(s, media) {
				return errors.New("a sample is not in the file")
			}
			if video && !units(data[s.at:s.at+s.size]) {
				return errors.New("a picture is not whole")
			}
		}
		if video {
			pictures += len(samples)
		}
	}
	if pictures == 0 {
		return errors.New("there are no pictures")
	}
	return nil
}

type sample struct{ at, size int }

func within(s sample, media []box) bool {
	for _, m := range media {
		if s.at >= m.start && s.at+s.size <= m.start+len(m.body) {
			return true
		}
	}
	return false
}

// units reports whether a picture in H.264 is made of whole units, each behind its
// length in 4 bytes.
func units(b []byte) bool {
	for len(b) > 0 {
		if len(b) < 5 {
			return false
		}
		n := uint64(binary.BigEndian.Uint32(b))
		if n == 0 || n > uint64(len(b)-4) || b[4]&0x80 != 0 {
			return false
		}
		b = b[4+n:]
	}
	return true
}

// table reads a box that has a count and then rows of numbers with 4 bytes each.
func (b box) table(skip, width int) ([][]uint32, error) {
	if len(b.body) < 8+skip {
		return nil, errBox
	}
	count, rest := int(binary.BigEndian.Uint32(b.body[4+skip:])), b.body[8+skip:]
	if count > len(rest)/(4*width) {
		return nil, errBox
	}
	rows := make([][]uint32, count)
	for i := range rows {
		rows[i] = make([]uint32, width)
		for j := range width {
			rows[i][j], rest = binary.BigEndian.Uint32(rest), rest[4:]
		}
	}
	return rows, nil
}

// track finds the samples of a track.
func track(t box) (list []sample, video bool, err error) {
	stbl, err := t.inside("mdia", "minf", "stbl")
	if err != nil {
		return nil, false, err
	}
	var chunks, runs, sizes [][]uint32
	for _, x := range []struct {
		name        string
		skip, width int
		into        *[][]uint32
	}{{"stco", 0, 1, &chunks}, {"stsc", 0, 3, &runs}, {"stsz", 4, 1, &sizes}} {
		b, err := stbl.inside(x.name)
		if err != nil {
			return nil, false, err
		}
		if x.name == "stsz" && len(b.body) >= 12 && binary.BigEndian.Uint32(b.body[4:]) != 0 {
			return nil, false, errors.New("all samples have one size")
		}
		if *x.into, err = b.table(x.skip, x.width); err != nil {
			return nil, false, err
		}
	}
	kinds, err := stbl.inside("stsd")
	if err != nil {
		return nil, false, err
	}
	video = len(kinds.body) >= 16 && string(kinds.body[12:16]) == "avc1"
	if len(runs) == 0 || runs[0][0] != 1 {
		return nil, false, errors.New("the tables do not fit")
	}
	next, run := 0, 0
	for i, c := range chunks {
		for run+1 < len(runs) && int(runs[run+1][0]) <= i+1 {
			run++
		}
		at := int(c[0])
		for range runs[run][1] {
			if next == len(sizes) {
				return nil, false, errors.New("the tables do not fit")
			}
			size := int(sizes[next][0])
			list = append(list, sample{at, size})
			at += size
			next++
		}
	}
	if next != len(sizes) {
		return nil, false, errors.New("the tables do not fit")
	}
	return list, video, nil
}
