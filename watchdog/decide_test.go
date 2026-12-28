package main

import (
	"testing"
	"time"
)

func TestDecide(t *testing.T) {
	now := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	fresh, stale := ago(time.Minute), ago(5*time.Minute)

	for _, tt := range []struct {
		name  string
		state state
		seen  observation
		want  action
		phase phase
	}{
		{"healthy", state{phaseOK, ago(time.Hour)}, observation{Beat: fresh}, actNone, phaseOK},
		{"first run", state{}, observation{Beat: fresh}, actNone, ""},
		{"a slow OS reboot", state{phaseOK, ago(time.Hour)}, observation{Beat: ago(beatStale - time.Second)}, actNone, phaseOK},
		{"down", state{phaseOK, ago(time.Hour)}, observation{Beat: stale}, actRestart, phaseRestarted},
		{"never seen", state{}, observation{}, actRestart, phaseRestarted},
		{"waiting for the restart", state{phaseRestarted, ago(time.Minute)}, observation{Beat: stale}, actNone, phaseRestarted},
		{"the restart helped", state{phaseRestarted, ago(2 * time.Minute)}, observation{Beat: fresh}, actRecovered, phaseOK},
		{"the restart did not help", state{phaseRestarted, ago(restartGrace)}, observation{Beat: stale}, actStop, phaseStopping},
		{"still stopping", state{phaseStopping, ago(time.Minute)}, observation{Beat: stale}, actStop, phaseStopping},
		{"back while stopping", state{phaseStopping, ago(time.Minute)}, observation{Beat: fresh}, actStop, phaseStopping},
		{"stopped", state{phaseStopping, ago(time.Minute)}, observation{Beat: stale, ServerStopped: true}, actStandby, phaseFailedOver},
		{"cannot be stopped", state{phaseStopping, ago(stopGrace)}, observation{Beat: stale}, actStandby, phaseFailedOver},
		{"on the standby", state{phaseFailedOver, ago(time.Hour)}, observation{Beat: stale, StandbyWanted: true, ServerStopped: true}, actNone, phaseFailedOver},
		{"never confirmed to have stopped", state{phaseFailedOver, ago(time.Hour)}, observation{Beat: stale, StandbyWanted: true}, actStopAgain, phaseFailedOver},
		{"both running", state{phaseFailedOver, ago(time.Hour)}, observation{Beat: fresh, StandbyWanted: true}, actDuplicate, phaseFailedOver},
		{"stopped a moment ago", state{phaseFailedOver, ago(time.Minute)}, observation{Beat: fresh, StandbyWanted: true, ServerStopped: true}, actNone, phaseFailedOver},
		{"the standby was stopped by hand", state{phaseFailedOver, ago(time.Hour)}, observation{Beat: stale}, actNone, phaseReturning},
		{"waiting for the server to return", state{phaseReturning, ago(time.Minute)}, observation{Beat: stale}, actNone, phaseReturning},
		{"returned after a while", state{phaseReturning, ago(time.Minute)}, observation{Beat: fresh}, actReturned, phaseOK},
		{"changed their mind", state{phaseReturning, ago(time.Minute)}, observation{Beat: stale, StandbyWanted: true, ServerStopped: true}, actNone, phaseFailedOver},
		{"nothing came back", state{phaseReturning, ago(returnGrace)}, observation{Beat: stale}, actGiveUp, phaseStopping},
		{"returned by hand", state{phaseFailedOver, ago(time.Hour)}, observation{Beat: fresh}, actReturned, phaseOK},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.seen.Now = now
			got, next := decide(tt.state, tt.seen)
			if got != tt.want || next.Phase != tt.phase {
				t.Errorf("decide = %q, %q; want %q, %q", got, next.Phase, tt.want, tt.phase)
			}
			if tt.state.Phase == next.Phase && !next.Since.Equal(tt.state.Since) {
				t.Errorf("the clock was reset to %s", next.Since)
			}
		})
	}
}
