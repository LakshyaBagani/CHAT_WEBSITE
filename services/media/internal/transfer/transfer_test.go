package transfer

import (
	"slices"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
)

func TestMissingParts(t *testing.T) {
	part := func(n int, state media.PartState) media.TransferPart {
		return media.TransferPart{Number: n, State: state}
	}
	for name, tt := range map[string]struct {
		parts []media.TransferPart
		total int
		want  []int
	}{
		"nothing to send":  {nil, 0, nil},
		"all there":        {[]media.TransferPart{part(1, media.PartSaved), part(2, media.PartReady)}, 2, nil},
		"one uploading":    {[]media.TransferPart{part(1, media.PartUploading), part(2, media.PartReady)}, 2, []int{1}},
		"gaps and the end": {[]media.TransferPart{part(2, media.PartReady), part(4, media.PartReady)}, 5, []int{1, 3, 5}},
	} {
		t.Run(name, func(t *testing.T) {
			if got := missingParts(tt.parts, tt.total); !slices.Equal(got, tt.want) {
				t.Errorf("missing %v, want %v", got, tt.want)
			}
		})
	}
	if got := missingParts(nil, 1<<40); len(got) != maxListed {
		t.Errorf("%d numbers listed, want %d", len(got), maxListed)
	}
}
