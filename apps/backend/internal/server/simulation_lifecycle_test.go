package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	contracts "github.com/Giuseppe-Compagnone/lwn-contracts/generated"
	engineTypes "github.com/Giuseppe-Compagnone/lwn-engine/types"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"lwn-simulator-backend/internal/repositories"
	"lwn-simulator-backend/internal/services"
)

// TestSimulationLifecycleOverHTTP exercises the run lifecycle through the real
// HTTP routes and the websocket entry point: conflicting control requests are
// rejected, the snapshot endpoint never rewinds a lifecycle transition, log
// reads are complete once stop returns, and a restart restores a paused run
// as paused while never reviving a stopped one.
func TestSimulationLifecycleOverHTTP(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dir := t.TempDir()

	newRouter := func() (*gin.Engine, *services.ProfileRuntimeManager, string) {
		profiles := services.NewProfileService(repositories.NewProfileRepository(dir), dir)
		profile, err := profiles.EnsureDefaultProfile()
		if err != nil {
			t.Fatal(err)
		}
		manager := services.NewProfileRuntimeManager(dir, profiles, engineTypes.Options{}, nil)
		router := gin.New()
		registerRoutes(router, "8080", Services{Profile: profiles, Profiles: manager})
		return router, manager, profile.ID
	}

	router, _, profileID := newRouter()
	base := "/api/profiles/" + profileID
	request := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		return w
	}
	snapshotStatus := func(want contracts.SimulationStatus) {
		t.Helper()
		w := request(http.MethodGet, base+"/simulation/snapshot", "")
		if w.Code != http.StatusOK {
			t.Fatalf("snapshot status = %d, want 200: %s", w.Code, w.Body)
		}
		var snapshot contracts.SimulationSnapshot
		if err := json.Unmarshal(w.Body.Bytes(), &snapshot); err != nil {
			t.Fatal(err)
		}
		if snapshot.State.Status != want {
			t.Fatalf("snapshot status = %s, want %s", snapshot.State.Status, want)
		}
	}

	request(http.MethodPost, base+"/device/create-device", `{
		"name":"Sensor","devEUI":"70B3D57ED0001001","class":"class-a","activation":"abp",
		"ABPConfig":{"devAddr":"26011BDA","nwkSKey":"00112233445566778899AABBCCDDEEFF","appSKey":"FFEEDDCCBBAA99887766554433221100"},
		"locationConfig":{"latitude":37.5,"longitude":15.1,"altitude":100,"region":"EU868"},
		"RX1Config":{"delay":1000,"duration":1000,"dataRateOffset":0},
		"RX2Config":{"delay":2000,"duration":1000,"channelFrequency":869525000,"dataRate":0,"ACKTimeout":2000},
		"frameConfig":{"fPort":10,"retransmission":0,"FCntUp":0,"FCntDown":0},
		"payloadConfig":{"uplinkInterval":10,"oversizedPayloadBehavior":"truncate","MType":"unconfirmed-data-up","payload":"initial","base64Encoded":false},
		"advancedConfig":{"antennaRange":1500,"ADREnabled":true}
	}`)

	if w := request(http.MethodPost, base+"/simulation/start", `{"speed":1}`); w.Code != http.StatusOK {
		t.Fatalf("start = %d: %s", w.Code, w.Body)
	}
	if w := request(http.MethodPost, base+"/simulation/start", `{"speed":1}`); w.Code != http.StatusConflict {
		t.Fatalf("second start = %d, want 409: %s", w.Code, w.Body)
	}
	if w := request(http.MethodPost, base+"/simulation/pause", ""); w.Code != http.StatusOK {
		t.Fatalf("pause = %d: %s", w.Code, w.Body)
	}
	if w := request(http.MethodPost, base+"/simulation/pause", ""); w.Code != http.StatusConflict {
		t.Fatalf("second pause = %d, want 409: %s", w.Code, w.Body)
	}
	snapshotStatus(contracts.SimulationStatusPaused)
	if w := request(http.MethodPost, base+"/simulation/resume", ""); w.Code != http.StatusOK {
		t.Fatalf("resume = %d: %s", w.Code, w.Body)
	}
	snapshotStatus(contracts.SimulationStatusRunning)
	if w := request(http.MethodPost, base+"/simulation/stop", ""); w.Code != http.StatusOK {
		t.Fatalf("stop = %d: %s", w.Code, w.Body)
	}
	// The snapshot endpoint must never rewind a lifecycle transition that was
	// already pushed: after stop, queries keep observing the stopped state.
	snapshotStatus(contracts.SimulationStatusStopped)
	if w := request(http.MethodPost, base+"/simulation/pause", ""); w.Code != http.StatusConflict {
		t.Fatalf("pause after stop = %d, want 409: %s", w.Code, w.Body)
	}

	// Once stop returned success the run history, including the final summary,
	// must be fully readable through the log queries.
	logsResponse := request(http.MethodGet, base+"/simulation/logs", "")
	if logsResponse.Code != http.StatusOK {
		t.Fatalf("logs = %d: %s", logsResponse.Code, logsResponse.Body)
	}
	var runs contracts.SimulationRunsResponse
	if err := json.Unmarshal(logsResponse.Body.Bytes(), &runs); err != nil {
		t.Fatal(err)
	}
	if len(runs.Runs) != 1 || runs.Runs[0].Summary.Status != contracts.SimulationRunStatusStopped || runs.Runs[0].Summary.EndedAtMilliseconds == nil {
		t.Fatalf("run was not finalized when stop returned: %+v", runs.Runs)
	}
	eventsResponse := request(http.MethodGet, base+"/simulation/logs/"+runs.Runs[0].Summary.Id+"/events?limit=1000", "")
	if eventsResponse.Code != http.StatusOK {
		t.Fatalf("log events = %d: %s", eventsResponse.Code, eventsResponse.Body)
	}
	var events contracts.SimulationEventsResponse
	if err := json.Unmarshal(eventsResponse.Body.Bytes(), &events); err != nil {
		t.Fatal(err)
	}
	var sawStarted, sawStopped bool
	for _, event := range events.Events {
		sawStarted = sawStarted || event.Type == contracts.SimulationStarted
		sawStopped = sawStopped || event.Type == contracts.SimulationStopped
	}
	if !sawStarted || !sawStopped {
		t.Fatalf("log events are incomplete after stop: started=%v stopped=%v", sawStarted, sawStopped)
	}

	// A websocket client that connects after the stop observes the stopped
	// snapshot, consistent with what was pushed before.
	server := httptest.NewServer(router)
	defer server.Close()
	connection, _, err := websocket.DefaultDialer.Dial("ws"+server.URL[len("http"):]+base+"/simulation/ws", nil)
	if err != nil {
		t.Fatalf("dial simulation websocket: %v", err)
	}
	defer connection.Close()
	_ = connection.SetReadDeadline(time.Now().Add(2 * time.Second))
	var initial contracts.SimulationWebSocketMessage
	if err := connection.ReadJSON(&initial); err != nil {
		t.Fatalf("read initial websocket message: %v", err)
	}
	if initial.Type != contracts.SimulationSnapshotMessage || initial.Snapshot == nil || initial.Snapshot.State.Status != contracts.SimulationStatusStopped {
		t.Fatalf("reconnected client observed %+v, want a stopped snapshot", initial)
	}

	// A backend restart must not revive the stopped run.
	restarted, restartedManager, _ := newRouter()
	if err := restartedManager.RestorePersisted(context.Background()); err != nil {
		t.Fatalf("restore after clean stop: %v", err)
	}
	stoppedSnapshot := httptest.NewRecorder()
	restarted.ServeHTTP(stoppedSnapshot, httptest.NewRequest(http.MethodGet, base+"/simulation/snapshot", nil))
	if stoppedSnapshot.Code != http.StatusConflict {
		t.Fatalf("snapshot after restart = %d, want 409 (stopped runs stay down): %s", stoppedSnapshot.Code, stoppedSnapshot.Body)
	}

	// A run paused across a restart comes back paused, not running.
	if w := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, base+"/simulation/start", strings.NewReader(`{"speed":1}`))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		restarted.ServeHTTP(w, req)
		return w
	}(); w.Code != http.StatusOK {
		t.Fatalf("restart start = %d: %s", w.Code, w.Body)
	}
	pauseRecorder := httptest.NewRecorder()
	restarted.ServeHTTP(pauseRecorder, httptest.NewRequest(http.MethodPost, base+"/simulation/pause", nil))
	if pauseRecorder.Code != http.StatusOK {
		t.Fatalf("pause before restart = %d: %s", pauseRecorder.Code, pauseRecorder.Body)
	}

	restored, restoredManager, _ := newRouter()
	if err := restoredManager.RestorePersisted(context.Background()); err != nil {
		t.Fatalf("restore paused run: %v", err)
	}
	pausedSnapshot := httptest.NewRecorder()
	restored.ServeHTTP(pausedSnapshot, httptest.NewRequest(http.MethodGet, base+"/simulation/snapshot", nil))
	if pausedSnapshot.Code != http.StatusOK {
		t.Fatalf("snapshot of restored run = %d: %s", pausedSnapshot.Code, pausedSnapshot.Body)
	}
	var restoredSnapshot contracts.SimulationSnapshot
	if err := json.Unmarshal(pausedSnapshot.Body.Bytes(), &restoredSnapshot); err != nil {
		t.Fatal(err)
	}
	if restoredSnapshot.State.Status != contracts.SimulationStatusPaused {
		t.Fatalf("restored run status = %s, want paused", restoredSnapshot.State.Status)
	}
	stopRecorder := httptest.NewRecorder()
	restored.ServeHTTP(stopRecorder, httptest.NewRequest(http.MethodPost, base+"/simulation/stop", nil))
	if stopRecorder.Code != http.StatusOK {
		t.Fatalf("stop restored run = %d: %s", stopRecorder.Code, stopRecorder.Body)
	}
}
