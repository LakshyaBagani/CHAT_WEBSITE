package media

import (
	"testing"
	"time"
)

func TestSizes(t *testing.T) {
	for name, tt := range map[string]struct {
		size     int64
		partSize int64
		count    int
		last     int64
	}{
		"one byte":         {1, 8 << 20, 1, 1},
		"exactly one part": {8 << 20, 8 << 20, 1, 8 << 20},
		"one byte more":    {8<<20 + 1, 8 << 20, 2, 1},
		"512 MB":           {512 << 20, 8 << 20, 64, 8 << 20},
		"over 512 MB":      {512<<20 + 1, 16 << 20, 33, 1},
		"2 GB":             {2 << 30, 16 << 20, 128, 16 << 20},
	} {
		t.Run(name, func(t *testing.T) {
			f := File{Size: tt.size, PartSize: PartSize(tt.size)}
			if f.PartSize != tt.partSize || f.PartCount() != tt.count || f.SizeOfPart(tt.count) != tt.last {
				t.Errorf("part size %d, %d parts, last %d", f.PartSize, f.PartCount(), f.SizeOfPart(tt.count))
			}
			var sum int64
			for n := 1; n <= f.PartCount(); n++ {
				sum += f.SizeOfPart(n)
			}
			if sum != tt.size {
				t.Errorf("the parts have %d bytes, want %d", sum, tt.size)
			}
		})
	}
}

func TestMaxSize(t *testing.T) {
	for kind, want := range map[Kind]int64{Document: 2 << 30, Video: 100 << 20, Photo: 16 << 20, Voice: 16 << 20, Avatar: 2 << 20, "gif": 0, "": 0} {
		if got := kind.MaxSize(); got != want {
			t.Errorf("%q: %d, want %d", kind, got, want)
		}
	}
}

func TestUsable(t *testing.T) {
	const ttl = 30 * 24 * time.Hour
	sent := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for name, tt := range map[string]struct {
		file File
		at   time.Duration
		want bool
	}{
		"just before":   {File{State: Ready}, ttl - 1, true},
		"after 30 days": {File{State: Ready}, ttl, false},
		"pinned":        {File{State: Ready, Pinned: true}, 2 * ttl, true},
		"uploading":     {File{State: Uploading}, 0, false},
		"deleted":       {File{State: Deleted, Pinned: true}, 0, false},
	} {
		t.Run(name, func(t *testing.T) {
			tt.file.LastSentAt = sent
			if got := tt.file.Usable(sent.Add(tt.at), ttl); got != tt.want {
				t.Errorf("Usable = %v", got)
			}
		})
	}
}

func TestParseID(t *testing.T) {
	for text, ok := range map[string]bool{
		"0197f3a0-0000-7000-8000-000000000001": true,
		"00000000-0000-0000-0000-000000000000": false,
		"0197f3a0000070008000000000000001":     false,
		"":                                     false,
	} {
		if _, err := ParseID[FileID](text); (err == nil) != ok {
			t.Errorf("ParseID(%q) error %v", text, err)
		}
	}
}
