package task

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
)

func TestTask_StableID_deterministicForSameContent(t *testing.T) {
	a := Task{DownloadURL: "https://tracker/x.torrent?pk=1", Name: "Movie", Indexer: "idx"}
	b := Task{DownloadURL: "https://tracker/x.torrent?pk=1", Name: "Movie", Indexer: "idx"}

	assert.Equal(t, a.StableID(), b.StableID(), "redelivered identical payloads share an id")
	assert.NotEqual(t, uuid.Nil, a.StableID())
}

func TestTask_StableID_distinguishesContent(t *testing.T) {
	base := Task{DownloadURL: "https://tracker/x.torrent", Name: "Movie", Indexer: "idx"}

	otherURL := base
	otherURL.DownloadURL = "https://tracker/y.torrent"

	otherName := base
	otherName.Name = "Other"

	otherIndexer := base
	otherIndexer.Indexer = "other"

	id := base.StableID()
	assert.NotEqual(t, id, otherURL.StableID())
	assert.NotEqual(t, id, otherName.StableID())
	assert.NotEqual(t, id, otherIndexer.StableID())
}

func TestTask_StableID_keepsExplicitID(t *testing.T) {
	id := uuid.New()
	tk := Task{ID: id, DownloadURL: "https://tracker/x.torrent", Name: "Movie"}

	assert.Equal(t, id, tk.StableID())
}

func TestTask_StableID_emptyContentIsStable(t *testing.T) {
	// even an empty task gets a fixed id, so two empty payloads dedupe together
	assert.Equal(t, Task{}.StableID(), Task{}.StableID())
}
