/*
** Copyright (c) 2026 Oracle and/or its affiliates.
**
** The Universal Permissive License (UPL), Version 1.0
**
** Subject to the condition set forth below, permission is hereby granted to any
** person obtaining a copy of this software, associated documentation and/or data
** (collectively the "Software"), free of charge and under any and all copyright
** rights in the Software, and any and all patent rights owned or freely
** licensable by each licensor hereunder covering either (i) the unmodified
** Software as contributed to or provided by such licensor, or (ii) the Larger
** Works (as defined below), to deal in both
**
** (a) the Software, and
** (b) any piece of software and/or hardware listed in the lrgrwrks.txt file if
** one is included with the Software (each a "Larger Work" to which the Software
** is contributed by such licensor),
**
** without restriction, including without limitation the rights to copy, create
** derivative works of, display, perform, and distribute the Software and make,
** use, sell, offer for sale, import, export, have made, and have sold copies of
** the Software and the Larger Work(s), and to sublicense the foregoing rights on
** either these or other terms.
**
** This license is subject to the following condition:
** The above copyright notice and either this complete permission notice or at a
** minimum a reference to the UPL must be included in all copies or substantial
** portions of the Software.
**
** THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
** IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
** FITNESS FOR A PARTICULAR PURPOSE, IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT
** HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN
** ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION
** WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */

package ttc

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync"
	"testing"

	"github.com/oracle/go-oracledb/v26/internal/driver/common"
	oracleErrors "github.com/oracle/go-oracledb/v26/oracle/errors"
)

// newValidatorTestConnection builds a connection whose request-end callbacks
// are installed and which can be passed to IsValid.
func newValidatorTestConnection(t *testing.T, streamer *mockStreamer) *connection {
	t.Helper()
	conn := newTransactionTestConnection(streamer)
	conn.sessCtx = common.NewSessionContext()
	conn.ns = &mockNetworkSession{inband: false}
	callbacks := buildRequestBoundaryCallbacks(conn)
	conn.initializeRequestBoundaryCallbacks(callbacks.requestStartCallbacks, callbacks.requestEndCallbacks)
	return conn
}

// inactiveEndOfCallOer builds a TTIOER whose End-of-Call status reports that no
// transaction is active on the server.
func inactiveEndOfCallOer() *tTIoer {
	return &tTIoer{
		_supportsEndOfCallStatus: true,
		eocStatus:                &endOfCallStatus{},
	}
}

// TestTransactionLifecyclePhaseClassification verifies that the single shared
// classification distinguishes a start that was never sent, an ending operation
// awaiting its terminal state, and a server-ended transaction instead of
// collapsing them onto one local boolean.
func TestTransactionLifecyclePhaseClassification(t *testing.T) {
	t.Parallel()

	shelf := newShelf[common.MessageType]()

	if got := shelf.currentTransactionLifecyclePhase(); got != noTransactionPhase {
		t.Fatalf("phase with no transaction = %d, want %d", got, noTransactionPhase)
	}

	tx := newTransaction(nil, context.Background())
	shelf.registerTransaction(tx)

	// Client requested the start but the piggyback was never flushed.
	tx.transactionState(transactionStartedClient)
	if got := shelf.currentTransactionLifecyclePhase(); got != startPendingPhase {
		t.Fatalf("unflushed start phase = %d, want %d", got, startPendingPhase)
	}

	// Once the start leaves the outgoing queue it is in flight / acknowledged.
	tx.markStartMessageFlushed()
	if got := shelf.currentTransactionLifecyclePhase(); got != serverActivePhase {
		t.Fatalf("flushed start phase = %d, want %d", got, serverActivePhase)
	}

	// Explicit server acknowledgment is also active.
	tx.transactionState(transactionStartedServer)
	if got := shelf.currentTransactionLifecyclePhase(); got != serverActivePhase {
		t.Fatalf("server started phase = %d, want %d", got, serverActivePhase)
	}

	// Ending operation sent, terminal state not yet received.
	tx.transactionState(transactionEndedClient)
	if got := shelf.currentTransactionLifecyclePhase(); got != endingPendingPhase {
		t.Fatalf("ending pending phase = %d, want %d", got, endingPendingPhase)
	}

	// Server ended but local registration not yet cleared.
	tx.transactionState(transactionEndedServer)
	if got := shelf.currentTransactionLifecyclePhase(); got != serverEndedPendingLocalPhase {
		t.Fatalf("server ended phase = %d, want %d", got, serverEndedPendingLocalPhase)
	}

	// A prepared sessionless transaction is local-only and counts as no
	// server transaction.
	sessionlessShelf := newShelf[common.MessageType]()
	sessionlessTx := newSessionlessTransaction(context.Background(), nil, []byte("gtid"), 30)
	sessionlessShelf.registerTransaction(sessionlessTx)
	if got := sessionlessShelf.currentTransactionLifecyclePhase(); got != noTransactionPhase {
		t.Fatalf("prepared sessionless phase = %d, want %d", got, noTransactionPhase)
	}
}

// TestBeginTxSecondStartRejectedWithoutSending verifies that a second BeginTx on
// the same connection returns the already-in-transaction error and never queues
// a second start message, including while the first start is still only queued.
func TestBeginTxSecondStartRejectedWithoutSending(t *testing.T) {
	t.Parallel()

	streamer := &mockStreamer{pullMsg: &mockOer{}}
	conn := newTransactionTestConnection(streamer)

	if _, err := conn.BeginTx(context.Background(), driver.TxOptions{}); err != nil {
		t.Fatalf("first BeginTx returned error: %v", err)
	}
	if streamer.pushedMsg.Len() != 1 {
		t.Fatalf("first BeginTx pushed %d messages, want 1", streamer.pushedMsg.Len())
	}

	// The start is still queued (unflushed); the second begin must be rejected
	// through the shared classification rather than a naive local flag.
	_, err := conn.BeginTx(context.Background(), driver.TxOptions{})
	if got := transactionErrorCode(t, err); got != oracleErrors.AlreadyInTransaction {
		t.Fatalf("second BeginTx error = %s, want %s", got, oracleErrors.AlreadyInTransaction)
	}
	if streamer.pushedMsg.Len() != 1 {
		t.Fatalf("rejected BeginTx queued another start: pushed = %d, want 1", streamer.pushedMsg.Len())
	}
}

// TestConcurrentBeginTxAllowsOnlyOneTransaction verifies that concurrent BeginTx
// calls on one connection never produce two active transactions and that only a
// single start message is ever queued.
func TestConcurrentBeginTxAllowsOnlyOneTransaction(t *testing.T) {
	t.Parallel()

	streamer := &mockStreamer{pullMsg: &mockOer{}}
	conn := newTransactionTestConnection(streamer)

	const goroutines = 16
	var wg sync.WaitGroup
	var successCount, rejectedCount int64
	var countsMu sync.Mutex

	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			_, err := conn.BeginTx(context.Background(), driver.TxOptions{})
			countsMu.Lock()
			defer countsMu.Unlock()
			if err == nil {
				successCount++
				return
			}
			if sqlErr, ok := err.(oracleErrors.SQLError); ok &&
				oracleErrors.ErrorCode(sqlErr.ErrorCode()) == oracleErrors.AlreadyInTransaction {
				rejectedCount++
			}
		}()
	}
	wg.Wait()

	if successCount != 1 {
		t.Fatalf("successful BeginTx count = %d, want 1", successCount)
	}
	if rejectedCount != goroutines-1 {
		t.Fatalf("rejected BeginTx count = %d, want %d", rejectedCount, goroutines-1)
	}
	if streamer.pushedMsg.Len() != 1 {
		t.Fatalf("concurrent BeginTx queued %d start messages, want 1", streamer.pushedMsg.Len())
	}
}

// TestCommitFailureInvalidatesConnection verifies that a commit which fails
// while reading the terminal state returns an identifiable transaction error,
// leaves the transaction registered and marks the connection non-reusable.
func TestCommitFailureInvalidatesConnection(t *testing.T) {
	t.Parallel()

	streamer := &mockStreamer{pullErr: errors.New("read failed")}
	conn := newValidatorTestConnection(t, streamer)
	tx := newTransaction(conn, context.Background())
	tx.transactionState(transactionStartedServer)
	conn.shelf.registerTransaction(tx)

	err := tx.Commit()
	if got := transactionErrorCode(t, err); got != oracleErrors.ErrorInTransaction {
		t.Fatalf("Commit error = %s, want %s", got, oracleErrors.ErrorInTransaction)
	}
	if conn.IsValid() {
		t.Fatal("connection should not be reusable after a commit with an unknown server outcome")
	}
	if !conn.shelf.isInTransaction() {
		t.Fatal("the transaction must remain registered after an inconclusive commit failure")
	}
	if got := tx.currentTransactionState(); got != transactionStartedServer {
		t.Fatalf("transaction state after failure = %d, want restored %d", got, transactionStartedServer)
	}
}

// TestRollbackFailureInvalidatesConnection verifies the same invalidation
// contract for an explicit Rollback.
func TestRollbackFailureInvalidatesConnection(t *testing.T) {
	t.Parallel()

	streamer := &mockStreamer{pullErr: errors.New("read failed")}
	conn := newValidatorTestConnection(t, streamer)
	tx := newTransaction(conn, context.Background())
	tx.transactionState(transactionStartedServer)
	conn.shelf.registerTransaction(tx)

	err := tx.Rollback()
	if got := transactionErrorCode(t, err); got != oracleErrors.ErrorInTransaction {
		t.Fatalf("Rollback error = %s, want %s", got, oracleErrors.ErrorInTransaction)
	}
	if conn.IsValid() {
		t.Fatal("connection should not be reusable after a rollback with an unknown server outcome")
	}
	if !conn.shelf.isInTransaction() {
		t.Fatal("the transaction must remain registered after an inconclusive rollback failure")
	}
}

// TestCommitWriteFailureInvalidatesConnection verifies the send-phase failure
// path (flush error) of the ending operation.
func TestCommitWriteFailureInvalidatesConnection(t *testing.T) {
	t.Parallel()

	streamer := &mockStreamer{
		pullMsg:  &mockOer{},
		flushErr: errors.New("flush failed"),
	}
	conn := newValidatorTestConnection(t, streamer)
	tx := newTransaction(conn, context.Background())
	tx.transactionState(transactionStartedServer)
	conn.shelf.registerTransaction(tx)

	if got := transactionErrorCode(t, tx.Commit()); got != oracleErrors.ErrorInTransaction {
		t.Fatalf("Commit error = %s, want %s", got, oracleErrors.ErrorInTransaction)
	}
	if conn.IsValid() {
		t.Fatal("connection should not be reusable after the ending message could not be sent")
	}
}

// TestCommitFailureRecoversWhenServerEndedTransaction verifies that when the
// ending operation reports a transport failure but the server actually ended
// the transaction (inactive End-of-Call status), the connection stays reusable.
func TestCommitFailureRecoversWhenServerEndedTransaction(t *testing.T) {
	t.Parallel()

	streamer := &mockStreamer{pullMsg: &mockOer{}}
	conn := newValidatorTestConnection(t, streamer)
	tx := newTransaction(conn, context.Background())
	tx.transactionState(transactionStartedServer)
	conn.shelf.registerTransaction(tx)

	// The terminal read fails with a transport error. Before that failure is
	// returned, process the server's inactive End-of-Call status to model the
	// case where the transaction actually ended on the server despite the read
	// failing.
	streamer.pullErr = errors.New("read failed after server end")
	streamer.pullMsg = nil
	streamer.pullErrHook = func(currentErr error) {
		if currentErr == nil {
			return
		}
		if _, err := conn._handleEndOfCallStatus(inactiveEndOfCallOer(), nil); err != nil {
			t.Fatalf("end-of-call handling failed: %v", err)
		}
	}

	if got := transactionErrorCode(t, tx.Commit()); got != oracleErrors.ErrorInTransaction {
		t.Fatalf("Commit error = %s, want %s", got, oracleErrors.ErrorInTransaction)
	}
	if !conn.IsValid() {
		t.Fatal("connection should be reusable once the server confirmed the transaction ended")
	}
	if conn.shelf.getTransaction() != nil {
		t.Fatal("a server-ended transaction should have been unregistered")
	}
	if got := tx.currentTransactionState(); got != transactionEndedServer {
		t.Fatalf("transaction state = %d, want %d", got, transactionEndedServer)
	}
}

// TestReturnRollbackFailureInvalidatesConnection verifies that the request-end
// rollback triggered when returning a connection goes through the same
// invalidation decision and surfaces ErrBadConn instead of being ignored.
func TestReturnRollbackFailureInvalidatesConnection(t *testing.T) {
	t.Parallel()

	streamer := &mockStreamer{pullErr: errors.New("rollback read failed")}
	conn := newValidatorTestConnection(t, streamer)
	tx := newTransaction(conn, context.Background())
	tx.transactionState(transactionStartedServer)
	conn.shelf.registerTransaction(tx)

	if conn.IsValid() {
		t.Fatal("IsValid should be false when the cleanup rollback fails")
	}
	// The abort must really have been sent over the message stream.
	assertTransactionFunction(t, streamer, common.SB4(otxenAbort), k2cmdAbort)
	if !conn.shelf.isInTransaction() {
		t.Fatal("the transaction must remain registered after a failed cleanup rollback")
	}
}

// TestReturnRollbackFailureRecoversWhenServerEnded verifies that a cleanup
// rollback whose transport fails after the server actually ended the
// transaction does not discard an otherwise reusable connection.
func TestReturnRollbackFailureRecoversWhenServerEnded(t *testing.T) {
	t.Parallel()

	streamer := &mockStreamer{pullMsg: &mockOer{}}
	conn := newValidatorTestConnection(t, streamer)
	tx := newTransaction(conn, context.Background())
	tx.transactionState(transactionStartedServer)
	conn.shelf.registerTransaction(tx)

	streamer.pullErr = errors.New("read failed after server end")
	streamer.pullMsg = nil
	streamer.pullErrHook = func(currentErr error) {
		if currentErr == nil {
			return
		}
		if _, err := conn._handleEndOfCallStatus(inactiveEndOfCallOer(), nil); err != nil {
			t.Fatalf("end-of-call handling failed: %v", err)
		}
	}

	if !conn.IsValid() {
		t.Fatal("IsValid should remain true once the server ended the transaction")
	}
	if conn.shelf.getTransaction() != nil {
		t.Fatal("the server-ended transaction should have been unregistered")
	}
}

// TestReturnDiscardsTransactionWhoseStartWasNeverSent verifies that a
// transaction whose start message never left the outgoing queue is dropped on
// return without sending an abort, because no server-side transaction exists.
func TestReturnDiscardsTransactionWhoseStartWasNeverSent(t *testing.T) {
	t.Parallel()

	streamer := &mockStreamer{pullMsg: &mockOer{}}
	conn := newValidatorTestConnection(t, streamer)

	if _, err := conn.BeginTx(context.Background(), driver.TxOptions{}); err != nil {
		t.Fatalf("BeginTx returned error: %v", err)
	}
	if got := conn.shelf.currentTransactionLifecyclePhase(); got != startPendingPhase {
		t.Fatalf("phase after BeginTx = %d, want %d", got, startPendingPhase)
	}
	// Clear the queued start so only a hypothetical abort would be observed.
	streamer.pushedMsg.Init()

	if !conn.IsValid() {
		t.Fatal("a connection with an unsent start should return to the pool as valid")
	}
	if conn.shelf.getTransaction() != nil {
		t.Fatal("the unsent transaction should have been unregistered")
	}
	if streamer.pushedMsg.Len() != 0 {
		t.Fatalf("no abort should be sent for an unsent start, pushed %d messages", streamer.pushedMsg.Len())
	}
}

// TestMessageStreamerFlushMarksStartMessageFlushed verifies through the real
// MessageStreamer that flushing the outgoing queue transitions a queued start
// out of the start-pending phase.
func TestMessageStreamerFlushMarksStartMessageFlushed(t *testing.T) {
	t.Parallel()

	buffer := NewArrayDataBuffer(2048)
	marshaller := NewNativeMarshalEngine(buffer, common.LITTLE_ENDIAN)
	shelf := newShelf[common.MessageType]()
	shelf.RegisterMarshaller(marshaller)
	streamer := NewMessageStreamer(shelf)

	tx := &transaction{_transactionState: transactionStartedClient}
	shelf.registerTransaction(tx)

	if tx.startMessageFlushed() {
		t.Fatal("a freshly queued start must not be reported as flushed")
	}
	if got := shelf.currentTransactionLifecyclePhase(); got != startPendingPhase {
		t.Fatalf("phase before flush = %d, want %d", got, startPendingPhase)
	}

	if err := streamer.Push(context.Background(), NewMockTTIpro()); err != nil {
		t.Fatalf("Push returned error: %v", err)
	}
	if err := streamer.Flush(context.Background()); err != nil {
		t.Fatalf("Flush returned error: %v", err)
	}

	if !tx.startMessageFlushed() {
		t.Fatal("Flush should mark the queued transaction start as sent")
	}
	if got := shelf.currentTransactionLifecyclePhase(); got != serverActivePhase {
		t.Fatalf("phase after flush = %d, want %d", got, serverActivePhase)
	}

	// A server-acknowledged transaction is not rewound into a flushed start.
	other := &transaction{_transactionState: transactionStartedServer}
	shelf.unregisterTransaction()
	shelf.registerTransaction(other)
	other.markStartMessageFlushed()
	if got := shelf.currentTransactionLifecyclePhase(); got != serverActivePhase {
		t.Fatalf("server-started phase = %d, want %d", got, serverActivePhase)
	}
}
