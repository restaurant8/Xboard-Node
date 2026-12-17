package kernel

import (
	"github.com/cedar2025/xboard-node/internal/tracker"
	"testing"
)

func TestHandoffOnlyAddsRemainingBytesAndResetsNewBaseline(t *testing.T) {
	tr := tracker.New()
	h := new(TrafficHandoff)
	h.SetTrafficHandoff(tr.RestoreTraffic, tr.ResetTrafficBaseline)
	previous := map[int][2]int64{1: {100, 200}}
	tr.Process(previous, nil, 0)
	tr.FlushTraffic()
	h.Observe(previous)
	h.Retire(func(stop <-chan struct{}) map[int][2]int64 {
		<-stop
		return map[int][2]int64{1: {104, 206}}
	})
	tr.Process(map[int][2]int64{1: {150, 250}}, nil, 0)
	h.Finish()
	h.Finish()
	if got := tr.FlushTraffic()[1]; got != [2]int64{154, 256} {
		t.Fatalf("wrong handoff total %v", got)
	}
}
