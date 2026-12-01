package task

import (
	"crypto/sha1"
	"strings"
	"time"

	"github.com/google/uuid"
)

type Task struct {
	ID                 uuid.UUID         `json:"id"`
	DownloadURL        string            `json:"download_url"`
	Name               string            `json:"name"`
	Category           string            `json:"category"`
	Tags               string            `json:"tags"`
	Indexer            string            `json:"indexer"`
	Size               uint64            `json:"size"` // torrent size in bytes if known (autobrr {{ .Size }}), 0 if unknown
	SchedulerType      string            `json:"scheduler_type"`
	MaxAllowedReplicas int               `json:"max_replicas"`
	Labels             map[string]string `json:"labels"`
	// Nodes and ForceAdd are accepted but not wired up yet.
	Nodes    []string `json:"nodes"`
	ForceAdd bool     `json:"force_add"`
}

type Event struct {
	ID        uuid.UUID `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	Task      Task      `json:"task"`
}

func NewEvent() Event {
	return Event{
		ID:        uuid.New(),
		Timestamp: time.Now().UTC(),
		Task:      Task{},
	}
}

// StableID returns a deterministic identifier for the task's content, so a
// redelivered webhook — the same torrent from the same source — maps to the
// same ID even though autobrr's payload carries no id. It is derived from the
// download URL (which includes the tracker passkey and identifies the
// torrent), the name and the indexer. A task that already has an ID keeps it.
func (t Task) StableID() uuid.UUID {
	if t.ID != uuid.Nil {
		return t.ID
	}

	var b strings.Builder
	b.WriteString(t.DownloadURL)
	b.WriteByte('|')
	b.WriteString(t.Name)
	b.WriteByte('|')
	b.WriteString(t.Indexer)

	sum := sha1.Sum([]byte(b.String()))

	// a version-5-like UUID built from the hash; any 16 bytes are a valid UUID
	var id uuid.UUID
	copy(id[:], sum[:])
	id[6] = (id[6] & 0x0f) | 0x50 // version 5
	id[8] = (id[8] & 0x3f) | 0x80 // RFC 4122 variant

	return id
}
