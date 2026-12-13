package http3

import (
	"testing"
)

func TestPriorityParseAndRoundTrip(t *testing.T) {
	cases := []struct {
		raw  string
		want StreamPriority
	}{
		{"", StreamPriority{Urgency: 3, Incremental: false}},
		{"u=0", StreamPriority{Urgency: 0, Incremental: false}},
		{"u=1, i", StreamPriority{Urgency: 1, Incremental: true}},
		{"i=?1, u=6", StreamPriority{Urgency: 6, Incremental: true}},
		{"u=2, i=?0", StreamPriority{Urgency: 2, Incremental: false}},
		{"u=99, unknown=1, i", StreamPriority{Urgency: 3, Incremental: true}},
	}
	for _, tc := range cases {
		got := ParsePriority(tc.raw)
		if got != tc.want {
			t.Fatalf("ParsePriority(%q) = %+v, want %+v", tc.raw, got, tc.want)
		}
	}

	wire, err := AppendPriorityUpdateFrame(nil, 12, StreamPriority{Urgency: 1, Incremental: true})
	if err != nil {
		t.Fatal(err)
	}
	var frames []Frame
	if err := ParseFrames(wire, 1024, func(f Frame) error {
		frames = append(frames, f)
		return nil
	}); err != nil || len(frames) != 1 || frames[0].Type != FramePriorityUpdateRequest {
		t.Fatalf("unexpected parsed PRIORITY_UPDATE: frames=%+v err=%v", frames, err)
	}
	cs := &ControlStreamState{PeerIsClient: true}
	settingsWire, err := AppendSettings(Settings{})
	if err != nil {
		t.Fatal(err)
	}
	var settingsFrames []Frame
	if err := ParseFrames(settingsWire, 1024, func(f Frame) error {
		settingsFrames = append(settingsFrames, f)
		return nil
	}); err != nil || len(settingsFrames) != 1 {
		t.Fatalf("ParseFrames(settings) failed: %v", err)
	}
	if _, err := cs.HandleFrame(settingsFrames[0]); err != nil {
		t.Fatalf("ControlStreamState.HandleFrame(SETTINGS) failed: %v", err)
	}
	if _, err := cs.HandleFrame(frames[0]); err != nil {
		t.Fatalf("ControlStreamState.HandleFrame(PRIORITY_UPDATE) failed: %v", err)
	}
	got := cs.PriorityFor(12)
	if got.Urgency != 1 || !got.Incremental {
		t.Fatalf("expected stream 12 priority u=1, i, got %+v", got)
	}
}

func TestPrioritySchedulerOrderingAndRoundRobin(t *testing.T) {
	sched := NewPriorityScheduler()
	sched.Set(0, StreamPriority{Urgency: 5, Incremental: false})
	sched.Set(4, StreamPriority{Urgency: 1, Incremental: false})
	sched.Set(8, StreamPriority{Urgency: 3, Incremental: true})
	sched.Set(12, StreamPriority{Urgency: 3, Incremental: true})

	order1 := sched.Order([]uint64{0, 4, 8, 12})
	if order1[0] != 4 || order1[3] != 0 {
		t.Fatalf("expected urgency 1 (stream 4) first and urgency 5 (stream 0) last, got %v", order1)
	}
	order2 := sched.Order([]uint64{0, 4, 8, 12})
	if order2[0] != 4 || order2[3] != 0 {
		t.Fatalf("expected urgency 1 (stream 4) first on second tick, got %v", order2)
	}
	// Incremental streams 8 and 12 should rotate across ticks.
	if order1[1] == order2[1] {
		t.Fatalf("expected round-robin rotation between incremental streams 8 and 12, got %v and %v", order1[1:3], order2[1:3])
	}
}
