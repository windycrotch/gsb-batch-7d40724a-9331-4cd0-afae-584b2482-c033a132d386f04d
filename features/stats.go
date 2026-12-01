package features

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api"
	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/knadh/koanf/v2"
	"github.com/nicksnyder/go-i18n/v2/i18n"
	log "github.com/sirupsen/logrus"
	bolt "go.etcd.io/bbolt"

	"github.com/aetaric/checkrr/logging"
)

// StatField identifies one of the counters tracked for a scan run. It is used
// instead of string field names so that counter updates and persistence happen
// under the same lock, which keeps current-stats consistent with the run that
// owns it.
type StatField int

const (
	StatFilesChecked StatField = iota
	StatHashMatches
	StatHashMismatches
	StatVideoFiles
	StatAudioFiles
	StatNonVideo
	StatUnknownFiles
	StatSonarrSubmissions
	StatRadarrSubmissions
	StatLidarrSubmissions
)

// externalStatSinks is a lock-free snapshot of the configured external stats
// destinations plus the counters needed to build a Splunk payload.
type externalStatSinks struct {
	writeAPI1     api.WriteAPIBlocking
	writeAPI2     api.WriteAPIBlocking
	splunk        bool
	splunkConf    Splunk
	splunkFields  SplunkFields
	splunkAddress string
}

type Stats struct {
	mu                sync.Mutex           `json:"-"`
	influxdb1         influxdb2.Client     `json:"-"`
	writeAPI1         api.WriteAPIBlocking `json:"-"`
	influxdb2         influxdb2.Client     `json:"-"`
	writeAPI2         api.WriteAPIBlocking `json:"-"`
	config            koanf.Koanf          `json:"-"`
	Log               logging.Log          `json:"-"`
	splunk            Splunk               `json:"-"`
	splunkConfigured  bool                 `json:"-"`
	active            bool                 `json:"-"` // a run currently owns this Stats value
	SonarrSubmissions uint64               `json:"sonarrSubmissions"`
	RadarrSubmissions uint64               `json:"radarrSubmissions"`
	LidarrSubmissions uint64               `json:"lidarrSubmissions"`
	FilesChecked      uint64               `json:"filesChecked"`
	HashMatches       uint64               `json:"hashMatches"`
	HashMismatches    uint64               `json:"hashMismatches"`
	VideoFiles        uint64               `json:"videoFiles"`
	AudioFiles        uint64               `json:"audioFiles"`
	UnknownFileCount  uint64               `json:"unknownFileCount"`
	NonVideo          uint64               `json:"nonVideo"`
	Running           bool                 `json:"running"`
	startTime         time.Time            `json:"-"`
	endTime           time.Time            `json:"-"`
	Diff              time.Duration        `json:"timeDiff"`
	DB                *bolt.DB             `json:"-"`
	Localizer         *i18n.Localizer      `json:"-"`
}

type SplunkStats struct {
	Fields *SplunkFields `json:"fields"`
	Time   int64         `json:"time"`
	Event  string        `json:"event"`
}

type SplunkFields struct {
	SonarrSubmissions uint64 `json:"metric_name:checkrr.sonarrSubmissions"`
	RadarrSubmissions uint64 `json:"metric_name:checkrr.radarrSubmissions"`
	LidarrSubmissions uint64 `json:"metric_name:checkrr.lidarrSubmissions"`
	FilesChecked      uint64 `json:"metric_name:checkrr.filesChecked"`
	HashMatches       uint64 `json:"metric_name:checkrr.hashMatches"`
	HashMismatches    uint64 `json:"metric_name:checkrr.hashMismatches"`
	VideoFiles        uint64 `json:"metric_name:checkrr.videoFiles"`
	AudioFiles        uint64 `json:"metric_name:checkrr.audioFiles"`
	UnknownFileCount  uint64 `json:"metric_name:checkrr.unknownFileCount"`
	NonVideo          uint64 `json:"metric_name:checkrr.nonVideo"`
}

type Splunk struct {
	address string
	token   string
}

// Init binds long-lived dependencies, clears any state left over from a
// previous run and (re)configures the external stats destinations. It is safe
// to call while another goroutine reads the current run state.
func (s *Stats) Init(logger logging.Log, db *bolt.DB, localizer *i18n.Localizer, config koanf.Koanf) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.influxdb1 != nil {
		s.influxdb1.Close()
		s.influxdb1 = nil
		s.writeAPI1 = nil
	}
	if s.influxdb2 != nil {
		s.influxdb2.Close()
		s.influxdb2 = nil
		s.writeAPI2 = nil
	}

	s.Log = logger
	s.DB = db
	s.Localizer = localizer
	s.active = false
	s.resetCountersLocked()
	s.startTime = time.Time{}
	s.endTime = time.Time{}
	s.Diff = 0
	s.Running = false
	s.splunk = Splunk{}
	s.splunkConfigured = false

	s.fromConfigLocked(&config)
}

func (s *Stats) fromConfigLocked(config *koanf.Koanf) {
	s.config = *config
	if len(config.Cut("influxdb1").Keys()) != 0 {
		influx := config.Cut("influxdb1")

		var token string
		if influx.String("user") != "" {
			token = fmt.Sprintf("%s:%s", influx.String("user"), influx.String("pass"))
		} else {
			token = ""
		}

		s.influxdb1 = influxdb2.NewClient(influx.String("url"), token)
		s.writeAPI1 = s.influxdb1.WriteAPIBlocking("", influx.String("bucket"))
		s.writeAPI1.EnableBatching()
		message := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
			MessageID: "StatsEnabled",
			TemplateData: map[string]interface{}{
				"System": "InfluxDB 1.x",
			},
		})
		s.Log.WithFields(log.Fields{"startup": true, "influxdb": "enabled"}).Info(message)
	}
	if len(config.Cut("influxdb2").Keys()) != 0 {
		influx := config.Cut("influxdb2")
		s.influxdb2 = influxdb2.NewClient(influx.String("url"), influx.String("token"))
		s.writeAPI2 = s.influxdb2.WriteAPIBlocking(influx.String("org"), influx.String("bucket"))
		s.writeAPI2.EnableBatching()
		message := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
			MessageID: "StatsEnabled",
			TemplateData: map[string]interface{}{
				"System": "InfluxDB 2.x",
			},
		})
		s.Log.WithFields(log.Fields{"startup": true, "influxdb": "enabled"}).Info(message)
	}
	if len(config.Cut("splunk").Keys()) != 0 {
		splunk := config.Cut("splunk")
		s.splunk = Splunk{address: splunk.String("address"), token: splunk.String("token")}
		s.splunkConfigured = true
		message := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
			MessageID: "StatsEnabled",
			TemplateData: map[string]interface{}{
				"System": "Splunk",
			},
		})
		s.Log.WithFields(log.Fields{"startup": true, "splunk stats": "enabled"}).Info(message)
	}
}

func (s *Stats) resetCountersLocked() {
	s.SonarrSubmissions = 0
	s.RadarrSubmissions = 0
	s.LidarrSubmissions = 0
	s.FilesChecked = 0
	s.HashMatches = 0
	s.HashMismatches = 0
	s.VideoFiles = 0
	s.AudioFiles = 0
	s.UnknownFileCount = 0
	s.NonVideo = 0
}

// Start begins a new run. The run becomes the sole owner of current-stats until
// Stop is called: only writes made while a run is active are persisted.
func (s *Stats) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.active {
		return fmt.Errorf("a stats run is already active")
	}

	s.resetCountersLocked()
	s.startTime = time.Now()
	s.endTime = time.Time{}
	s.Diff = 0
	s.Running = true
	s.active = true

	if err := s.writeCurrentLocked(); err != nil {
		s.logFailureLocked("Stats", err)
		return err
	}
	return nil
}

// Increment records one counter update and immediately persists the whole
// snapshot to current-stats. Once a run has been stopped, the update is dropped
// so a late write can never resurrect the run or overwrite its final counts.
func (s *Stats) Increment(field StatField) {
	s.mu.Lock()
	if !s.active {
		s.mu.Unlock()
		return
	}
	count := s.incrementLocked(field)
	sinks := s.sinksLocked()
	s.mu.Unlock()

	s.sendExternal(field, count, sinks)

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active {
		return
	}
	if err := s.writeCurrentLocked(); err != nil {
		s.logFailureLocked("Stats", err)
	}
}

func (s *Stats) incrementLocked(field StatField) uint64 {
	switch field {
	case StatFilesChecked:
		s.FilesChecked++
		return s.FilesChecked
	case StatHashMatches:
		s.HashMatches++
		return s.HashMatches
	case StatHashMismatches:
		s.HashMismatches++
		return s.HashMismatches
	case StatVideoFiles:
		s.VideoFiles++
		return s.VideoFiles
	case StatAudioFiles:
		s.AudioFiles++
		return s.AudioFiles
	case StatNonVideo:
		s.NonVideo++
		return s.NonVideo
	case StatUnknownFiles:
		s.UnknownFileCount++
		return s.UnknownFileCount
	case StatSonarrSubmissions:
		s.SonarrSubmissions++
		return s.SonarrSubmissions
	case StatRadarrSubmissions:
		s.RadarrSubmissions++
		return s.RadarrSubmissions
	case StatLidarrSubmissions:
		s.LidarrSubmissions++
		return s.LidarrSubmissions
	}
	return 0
}

func statFieldName(field StatField) string {
	switch field {
	case StatFilesChecked:
		return "FilesChecked"
	case StatHashMatches:
		return "HashMatches"
	case StatHashMismatches:
		return "HashMismatches"
	case StatVideoFiles:
		return "VideoFiles"
	case StatAudioFiles:
		return "AudioFiles"
	case StatNonVideo:
		return "NonVideo"
	case StatUnknownFiles:
		return "UnknownFiles"
	case StatSonarrSubmissions:
		return "Sonarr"
	case StatRadarrSubmissions:
		return "Radarr"
	case StatLidarrSubmissions:
		return "Lidarr"
	}
	return ""
}

func (s *Stats) sinksLocked() externalStatSinks {
	sinks := externalStatSinks{
		writeAPI1: s.writeAPI1,
		writeAPI2: s.writeAPI2,
		splunk:    s.splunkConfigured,
		splunkConf: s.splunk,
	}
	if s.splunkConfigured {
		sinks.splunkFields = SplunkFields{
			FilesChecked:      s.FilesChecked,
			HashMatches:       s.HashMatches,
			HashMismatches:    s.HashMismatches,
			SonarrSubmissions: s.SonarrSubmissions,
			RadarrSubmissions: s.RadarrSubmissions,
			LidarrSubmissions: s.LidarrSubmissions,
			VideoFiles:        s.VideoFiles,
			NonVideo:          s.NonVideo,
			AudioFiles:        s.AudioFiles,
			UnknownFileCount:  s.UnknownFileCount,
		}
	}
	return sinks
}

// sendExternal mirrors the legacy behaviour of pushing each counter update to
// InfluxDB and Splunk. These systems are independent of the bbolt ownership
// guarantees, so this is deliberately done without holding the stats lock.
func (s *Stats) sendExternal(field StatField, count uint64, sinks externalStatSinks) {
	fieldName := statFieldName(field)
	if sinks.writeAPI1 != nil {
		p := influxdb2.NewPointWithMeasurement("checkrr").
			AddField(fieldName, float64(count)).
			SetTime(time.Now())
		if err := sinks.writeAPI1.WritePoint(context.Background(), p); err != nil {
			s.Log.Error(err.Error())
		}
	}
	if sinks.writeAPI2 != nil {
		p := influxdb2.NewPointWithMeasurement("checkrr").
			AddField(fieldName, float64(count)).
			SetTime(time.Now())
		if err := sinks.writeAPI2.WritePoint(context.Background(), p); err != nil {
			s.Log.Error(err.Error())
		}
	}
	if sinks.splunk {
		splunkstats := SplunkStats{Event: "metric", Time: time.Now().Unix(), Fields: &sinks.splunkFields}
		address, token := sinks.splunkConf.address, sinks.splunkConf.token
		go func() {
			client := &http.Client{}
			j, _ := json.Marshal(splunkstats)
			var data = strings.NewReader(string(j))
			req, err := http.NewRequest("POST", address, data)
			if err != nil {
				s.Log.Warn(err)
				return
			}
			req.Header.Set("Authorization", fmt.Sprintf("Splunk %s", token))
			resp, err := client.Do(req)
			if err != nil {
				s.Log.Warn(err)
				return
			}
			if resp != nil {
				defer resp.Body.Close()
				if resp.StatusCode != 200 {
					message := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
						MessageID: "DBFailure",
						TemplateData: map[string]interface{}{
							"Code": resp.StatusCode,
						},
					})
					s.Log.Warn(message)
				}
			}
		}()
	}
}

// Stop finalizes the current run. It is idempotent, so a shutdown handler can
// call it safely even if the run has already finished. No write after Stop
// changes current-stats.
func (s *Stats) Stop() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.active {
		return nil
	}

	s.endTime = time.Now()
	s.Diff = s.endTime.Sub(s.startTime)
	s.Running = false
	s.active = false

	var firstErr error
	if err := s.writeCurrentLocked(); err != nil {
		s.logFailureLocked("Stats", err)
		firstErr = err
	}
	if err := s.writeHistoricalLocked(); err != nil {
		s.logFailureLocked("Stats", err)
		if firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// IsRunning reports whether a run currently owns the stats state.
func (s *Stats) IsRunning() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active
}

func (s *Stats) writeCurrentLocked() error {
	return s.writeStatsLocked("current-stats")
}

func (s *Stats) writeHistoricalLocked() error {
	return s.writeStatsLocked(time.Now().UTC().Format(time.RFC3339))
}

func (s *Stats) writeStatsLocked(key string) error {
	if s.DB == nil {
		return nil
	}
	marshal, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return s.DB.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("Checkrr-stats"))
		if b == nil {
			return fmt.Errorf("bucket Checkrr-stats not found")
		}
		return b.Put([]byte(key), marshal)
	})
}

func (s *Stats) logFailureLocked(module string, err error) {
	message := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "DBFailure",
		TemplateData: map[string]interface{}{
			"Error": err.Error(),
		},
	})
	s.Log.WithFields(log.Fields{"Module": module, "DB Update": "Failure"}).Warn(message)
}

func (s *Stats) Render() {
	t := table.NewWriter()
	t.SetOutputMirror(os.Stdout)

	s.mu.Lock()
	filesCheckedCount := s.FilesChecked
	hashMatchesCount := s.HashMatches
	hashMismatchesCount := s.HashMismatches
	sonarrSubmissionsCount := s.SonarrSubmissions
	radarrSubmissionsCount := s.RadarrSubmissions
	lidarrSubmissionsCount := s.LidarrSubmissions
	videoFilesCount := s.VideoFiles
	audioFilesCount := s.AudioFiles
	nonVideoCount := s.NonVideo
	unknownFileCountValue := s.UnknownFileCount
	diffValue := s.Diff
	s.mu.Unlock()

	filesChecked := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsFilesChecked",
	})
	hashMatches := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsHashMatches",
	})
	hashMismatches := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsHashMismatches",
	})
	sonarrSubmissions := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsSonarrSubmissions",
	})
	radarrSubmissions := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsRadarrSubmissions",
	})
	lidarrSubmissions := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsLidarrSubmissions",
	})
	videoFiles := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsVideoFiles",
	})
	audioFiles := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsAudioFiles",
	})
	nonVideo := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsOtherFiles",
	})
	unknownFileCount := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsUnknownFiles",
	})
	diff := s.Localizer.MustLocalize(&i18n.LocalizeConfig{
		MessageID: "StatsTimeDiff",
	})
	t.AppendRows([]table.Row{
		{filesChecked, filesCheckedCount},
		{hashMatches, hashMatchesCount},
		{hashMismatches, hashMismatchesCount},
		{sonarrSubmissions, sonarrSubmissionsCount},
		{radarrSubmissions, radarrSubmissionsCount},
		{lidarrSubmissions, lidarrSubmissionsCount},
		{videoFiles, videoFilesCount},
		{audioFiles, audioFilesCount},
		{nonVideo, nonVideoCount},
		{unknownFileCount, unknownFileCountValue},
		{diff, diffValue},
	})
	t.Render()
}

// Write is kept for backwards compatibility with external callers. New code
// should use Increment so the counter update and its persistence share one
// critical section.
func (s *Stats) Write(field string, count uint64) {
	for f := StatFilesChecked; f <= StatLidarrSubmissions; f++ {
		if statFieldName(f) == field {
			s.Increment(f)
			return
		}
	}
}
