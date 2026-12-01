package runtime

import (
	"testing"
	"time"

	contracts "github.com/Giuseppe-Compagnone/lwn-contracts/generated"
	"github.com/Giuseppe-Compagnone/lwn-engine/types"
)

func TestCheckpointRestoresPausedState(t *testing.T) {
	device := validDevice("a1c6e32b-4f0d-4b50-9fc5-000000000002")
	configureABP(&device)
	device.PayloadConfig.UplinkInterval = 10
	gateway := validGateway("6f0f1f30-7dc5-4bb3-a6f5-11b2ed9a7c02")

	first, err := New(contracts.SimulationConfig{Speed: 1}, []contracts.Device{device}, []contracts.Gateway{gateway}, types.Options{Clock: types.NewManualClock(0)})
	if err != nil {
		t.Fatalf("create first engine: %v", err)
	}
	startEngine(t, first)
	if err := first.Pause(); err != nil {
		t.Fatalf("pause first engine: %v", err)
	}
	checkpoint := first.Checkpoint()
	if checkpoint.State.Status != contracts.SimulationStatusPaused {
		t.Fatalf("checkpoint did not capture paused state: %s", checkpoint.State.Status)
	}
	stopEngine(t, first)

	second, err := New(contracts.SimulationConfig{Speed: 1}, []contracts.Device{device}, []contracts.Gateway{gateway}, types.Options{Clock: types.NewManualClock(0), Checkpoint: &checkpoint})
	if err != nil {
		t.Fatalf("restore engine: %v", err)
	}
	startEngine(t, second)
	defer stopEngine(t, second)

	// A checkpoint captured while paused must come back paused, not running.
	if status := second.Snapshot().State.Status; status != contracts.SimulationStatusPaused {
		t.Fatalf("restored engine status = %s, want paused", status)
	}
	if err := second.Resume(); err != nil {
		t.Fatalf("resume restored engine: %v", err)
	}
	if status := second.Snapshot().State.Status; status != contracts.SimulationStatusRunning {
		t.Fatalf("resumed engine status = %s, want running", status)
	}
}

func TestCheckpointRestoresSessionAndPendingSchedule(t *testing.T) {
	firstClock := types.NewManualClock(0)
	device := validDevice("a1c6e32b-4f0d-4b50-9fc5-000000000001")
	configureABP(&device)
	device.PayloadConfig.UplinkInterval = 10
	gateway := validGateway("6f0f1f30-7dc5-4bb3-a6f5-11b2ed9a7c01")

	first, err := New(contracts.SimulationConfig{Speed: 1}, []contracts.Device{device}, []contracts.Gateway{gateway}, types.Options{Clock: firstClock})
	if err != nil {
		t.Fatalf("create first engine: %v", err)
	}
	startEngine(t, first)
	waitForEventType(t, first.Events(), contracts.DeviceUplinkTransmitted)
	if err := firstClock.Advance(time.Second); err != nil {
		t.Fatalf("advance first engine: %v", err)
	}
	waitForEventType(t, first.Events(), contracts.GatewayPacketReceived)
	checkpoint := first.Checkpoint()
	stopEngine(t, first)

	secondClock := types.NewManualClock(time.Second)
	second, err := New(contracts.SimulationConfig{Speed: 1}, []contracts.Device{device}, []contracts.Gateway{gateway}, types.Options{Clock: secondClock, Checkpoint: &checkpoint})
	if err != nil {
		t.Fatalf("restore engine: %v", err)
	}
	startEngine(t, second)
	defer stopEngine(t, second)

	snapshot := second.Snapshot()
	if snapshot.Devices[0].FrameCounterUp != 1 || snapshot.Metrics.SuccessfulUplinks != 1 {
		t.Fatalf("checkpoint did not restore runtime state: %+v", snapshot)
	}
	if err := secondClock.Advance(9 * time.Second); err != nil {
		t.Fatalf("advance restored engine: %v", err)
	}
	waitForEventType(t, second.Events(), contracts.DeviceUplinkTransmitted)
}
