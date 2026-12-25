package file

import (
	"slices"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/storage"
)

func TestMissingParts(t *testing.T) {
	const part = 8 << 20
	f := media.File{Size: 2*part + 1, PartSize: part}
	for name, tt := range map[string]struct{ have, want []int }{
		"none":   {nil, []int{1, 2, 3}},
		"middle": {[]int{1, 3}, []int{2}},
		"all":    {[]int{1, 2, 3}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			var parts []storage.Part
			for _, n := range tt.have {
				parts = append(parts, storage.Part{Number: n})
			}
			if got := missingParts(f, parts); !slices.Equal(got, tt.want) {
				t.Errorf("missing %v, want %v", got, tt.want)
			}
		})
	}
}
