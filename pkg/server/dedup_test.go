package server

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeliveryLedger_claimCommitAndRelease(t *testing.T) {
	var l deliveryLedger

	taskID := uuid.New()
	node := "node1"

	commit, skip := l.claim(taskID, node)
	require.False(t, skip)
	require.NotNil(t, commit)

	// a second claim while the first is still open is a duplicate
	_, skip = l.claim(taskID, node)
	assert.True(t, skip)

	// the same task for another node is a different delivery
	commitOther, skip := l.claim(taskID, "node2")
	require.False(t, skip)
	commitOther(true)

	// the first attempt fails: it is released, so a retry may try again
	commit(false)
	commit, skip = l.claim(taskID, node)
	require.False(t, skip)
	commit(true)

	// after success the node cannot get the task again
	_, skip = l.claim(taskID, node)
	assert.True(t, skip)

	// another task id still goes through
	_, skip = l.claim(uuid.New(), node)
	assert.False(t, skip)
}

func TestDeliveryLedger_unknownTaskIDNotTracked(t *testing.T) {
	var l deliveryLedger

	commit, skip := l.claim(uuid.Nil, "node1")
	require.False(t, skip)
	assert.NotNil(t, commit)
	commit(true)

	// no state was kept, so every claim proceeds
	_, skip = l.claim(uuid.Nil, "node1")
	assert.False(t, skip)
}

func TestDeliveryLedger_evictsOldest(t *testing.T) {
	l := deliveryLedger{limit: 2}

	first, second := uuid.New(), uuid.New()

	c1, skip := l.claim(first, "node1")
	require.False(t, skip)
	c1(true)

	c2, skip := l.claim(second, "node1")
	require.False(t, skip)
	c2(true)

	third := uuid.New()
	c3, skip := l.claim(third, "node1")
	require.False(t, skip)
	c3(true)

	// the oldest entry is gone, so it can be delivered again
	_, skip = l.claim(first, "node1")
	assert.False(t, skip)

	// the newest ones remain deduplicated
	_, skip = l.claim(second, "node1")
	assert.True(t, skip)
	_, skip = l.claim(third, "node1")
	assert.True(t, skip)
}
