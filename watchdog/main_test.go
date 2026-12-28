package main

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

type fakePlatform struct {
	clock     time.Time
	lastBeat  time.Time
	saved     state
	server    string
	stopAfter int // この回数だけ頼まれたら止まる
	standby   bool
	failStart bool
	calls     []string
	urgent    int
}

func (f *fakePlatform) beat(context.Context) (time.Time, error)     { return f.lastBeat, nil }
func (f *fakePlatform) loadState(context.Context) (state, error)    { return f.saved, nil }
func (f *fakePlatform) saveState(_ context.Context, s state) error  { f.saved = s; return nil }
func (f *fakePlatform) serverState(context.Context) (string, error) { return f.server, nil }
func (f *fakePlatform) standbyWanted(context.Context) (bool, error) { return f.standby, nil }
func (f *fakePlatform) restartServer(_ context.Context, s string) error {
	f.calls = append(f.calls, "restart "+s)
	return nil
}
func (f *fakePlatform) stopServer(context.Context) error {
	f.calls = append(f.calls, "stop")
	if f.stopAfter--; f.stopAfter <= 0 {
		f.server = "stopped"
	}
	return nil
}
func (f *fakePlatform) startStandby(context.Context) error {
	if f.failStart {
		return errors.New("throttled")
	}
	f.calls = append(f.calls, "standby")
	f.standby = true
	return nil
}
func (f *fakePlatform) notify(_ context.Context, _, _ string, urgent bool) {
	if urgent {
		f.urgent++
	}
	f.calls = append(f.calls, "notify")
}

func newFake() (*fakePlatform, *watchdog) {
	f := &fakePlatform{clock: time.Unix(1_800_000_000, 0), server: "running", stopAfter: 1}
	f.lastBeat = f.clock
	f.saved = state{Phase: phaseOK, Since: f.clock}
	return f, &watchdog{platform: f, now: func() time.Time { return f.clock }, sleep: func(d time.Duration) { f.clock = f.clock.Add(d) }}
}

// minutes は Lambda を毎分呼びます。
func minutes(t *testing.T, f *fakePlatform, w *watchdog, n int) {
	t.Helper()
	next := f.clock
	for range n {
		next = next.Add(time.Minute)
		f.clock = next
		if err := w.run(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestFailsOverWhenTheRestartDoesNotHelp(t *testing.T) {
	f, w := newFake()
	minutes(t, f, w, 2)
	if len(f.calls) != 0 {
		t.Fatalf("acted too early: %q", f.calls)
	}
	minutes(t, f, w, 4)
	want := []string{"notify", "restart running", "notify", "stop", "standby", "notify"}
	if !slices.Equal(f.calls, want) || f.saved.Phase != phaseFailedOver || f.urgent != 2 {
		t.Fatalf("calls = %q, phase = %s, urgent = %d", f.calls, f.saved.Phase, f.urgent)
	}
	minutes(t, f, w, 10)
	if !slices.Equal(f.calls, want) {
		t.Errorf("kept acting on the standby: %q", f.calls)
	}

	f.standby, f.server, f.lastBeat = false, "running", f.clock.Add(time.Minute)
	minutes(t, f, w, 1)
	if f.saved.Phase != phaseOK {
		t.Errorf("phase = %s after returning by hand", f.saved.Phase)
	}
}

func TestRecoversAfterTheRestart(t *testing.T) {
	f, w := newFake()
	minutes(t, f, w, 3)
	f.lastBeat = f.clock.Add(30 * time.Second)
	minutes(t, f, w, 2)
	if want := []string{"notify", "restart running", "notify"}; !slices.Equal(f.calls, want) || f.saved.Phase != phaseOK {
		t.Errorf("calls = %q, phase = %s", f.calls, f.saved.Phase)
	}
}

func TestStartsAStoppedServer(t *testing.T) {
	f, w := newFake()
	f.server = "stopped"
	minutes(t, f, w, 3)
	if want := []string{"notify", "restart stopped"}; !slices.Equal(f.calls, want) {
		t.Errorf("calls = %q", f.calls)
	}
}

func TestRetriesTheStandby(t *testing.T) {
	f, w := newFake()
	f.failStart = true
	f.saved = state{Phase: phaseStopping, Since: f.clock}
	f.server = "stopped"
	if err := w.run(t.Context()); err == nil || f.saved.Phase != phaseStopping || f.urgent != 1 {
		t.Fatalf("err = %v, phase = %s, urgent = %d", err, f.saved.Phase, f.urgent)
	}
	f.failStart = false
	if err := w.run(t.Context()); err != nil || f.saved.Phase != phaseFailedOver {
		t.Errorf("err = %v, phase = %s", err, f.saved.Phase)
	}
}

func TestStartsTheStandbyEvenIfTheServerWillNotStop(t *testing.T) {
	f, w := newFake()
	f.stopAfter = 1000
	f.saved = state{Phase: phaseStopping, Since: f.clock}
	minutes(t, f, w, 4)
	if !f.standby || f.saved.Phase != phaseFailedOver {
		t.Errorf("standby = %t, phase = %s", f.standby, f.saved.Phase)
	}
}

func TestStartsTheStandbyAgainWhenTheServerDoesNotReturn(t *testing.T) {
	f, w := newFake()
	f.saved = state{Phase: phaseFailedOver, Since: f.clock}
	f.server, f.lastBeat = "stopped", time.Time{}
	minutes(t, f, w, 5)
	if len(f.calls) != 0 || f.saved.Phase != phaseReturning {
		t.Fatalf("calls = %q, phase = %s", f.calls, f.saved.Phase)
	}
	minutes(t, f, w, 1)
	if !f.standby || f.saved.Phase != phaseFailedOver || f.urgent != 2 {
		t.Errorf("standby = %t, phase = %s, urgent = %d", f.standby, f.saved.Phase, f.urgent)
	}
}

func TestStopsAServerThatKeepsRunningNextToTheStandby(t *testing.T) {
	f, w := newFake()
	f.saved, f.standby = state{Phase: phaseFailedOver, Since: f.clock}, true
	minutes(t, f, w, 2)
	if want := []string{"notify", "stop"}; !slices.Equal(f.calls, want) || f.urgent != 1 {
		t.Errorf("calls = %q, urgent = %d", f.calls, f.urgent)
	}
}
