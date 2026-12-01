package ducktape

const (
	ExecuteRoute = "/api/execute"
	QueryRoute   = "/api/query"
	AppendRoute  = "/api/append"
	PingRoute    = "/api/ping"

	// ZerobusAppendArrowRoute streams an Arrow IPC stream (a schema, then record batches) into a Databricks Delta
	// table through Zerobus's Arrow Flight path. The schema's field names and types must match the table's.
	ZerobusAppendArrowRoute = "/api/zerobus/append-arrow"

	// ZerobusCheckRoute opens a Zerobus stream for a table and closes it without writing, to check the endpoint, the
	// service principal's secret and its access to the table.
	ZerobusCheckRoute = "/api/zerobus/check"

	DuckDBConnectionStringHeader = "X-DuckDB-Connection-String"
	DuckDBDatabaseHeader         = "X-DuckDB-Database"
	DuckDBSchemaHeader           = "X-DuckDB-Schema"
	DuckDBTableHeader            = "X-DuckDB-Table"

	// ZerobusEndpointHeader is the workspace's Zerobus endpoint, such as https://<id>.zerobus.<region>.cloud.databricks.com.
	ZerobusEndpointHeader = "X-Zerobus-Endpoint"
	// ZerobusWorkspaceURLHeader is the workspace URL, used to get OAuth tokens.
	ZerobusWorkspaceURLHeader = "X-Zerobus-Workspace-URL"
	// ZerobusTableHeader is the target table as catalog.schema.table.
	ZerobusTableHeader        = "X-Zerobus-Table"
	ZerobusClientIDHeader     = "X-Zerobus-Client-ID"
	ZerobusClientSecretHeader = "X-Zerobus-Client-Secret"

	// RecommendedBufferSize is the recommended buffer size for streaming appends.
	RecommendedBufferSize = 1 << 20 // 1 MB
)

type QueryRequest struct {
	Query string `json:"query"`
	Args  []any  `json:"args"`
}

type QueryResponse struct {
	Rows  []map[string]any `json:"rows"`
	Error *string          `json:"error"`
}

type ExecuteStatement struct {
	Query string `json:"query"`
	Args  []any  `json:"args"`
}

type ExecuteRequest struct {
	Statements []ExecuteStatement `json:"statements"`
}

type ExecuteResponse struct {
	RowsAffectedCount int64   `json:"rowsAffected"`
	Error             *string `json:"error"`
}

func (r ExecuteResponse) LastInsertId() (int64, error) {
	return 0, nil
}

func (r ExecuteResponse) RowsAffected() (int64, error) {
	return r.RowsAffectedCount, nil
}

type RowMessage struct {
	Values []any `json:"rv"`
}

// Append completion statuses. Every /api/append response carries one of these, giving the
// caller a deterministic decision for retry.
const (
	// AppendStatusCommitted means the whole batch was committed atomically. RowsAppended is the
	// exact number of rows now visible in the table. The request must not be retried.
	AppendStatusCommitted = "committed"
	// AppendStatusNotCommitted means none of the batch's rows are visible. The whole request is
	// safe to retry as-is (zero duplicate risk). This covers malformed rows, scanner-buffer
	// overflow, column-count mismatch, client cancellation and shutdown-driven aborts.
	AppendStatusNotCommitted = "not_committed"
	// AppendStatusCommittedPartial means RowsAppended rows are durably committed even though the
	// request failed (for example the response could not be delivered). A retry must skip the first
	// RowsAppended rows of the batch to avoid duplicates.
	AppendStatusCommittedPartial = "committed_partial"
)

// Retry boundaries implied by the status values:
//   - not_committed: retry the entire batch, starting at row 0.
//   - committed_partial: retry starting at row RowsAppended.
type RowMessageResult struct {
	Row RowMessage `json:"row"`
	// Err stops the append. Append returns it wrapped, so callers can match it with errors.Is or errors.As.
	Err error `json:"-"`
}

type ZerobusCheckResponse struct {
	Error *string `json:"error"`
}

// AppendResponse is the completion contract for /api/append.
//
// On HTTP 200, Status is AppendStatusCommitted and RowsAppended equals the number of rows
// durably committed for the request. On failure, Status distinguishes a fully rolled-back batch
// (AppendStatusNotCommitted, safe to retry wholesale) from one where RowsAppended rows already
// committed (AppendStatusCommittedPartial, retry must skip those rows). Retryable reports whether
// the caller should retry at all; the exact retry boundary is RowsAppended.
type AppendResponse struct {
	RowsAppended int64 `json:"rowsAppended"`
	// Status is the completion status; one of the AppendStatus* constants. Empty on older servers.
	Status string `json:"status,omitempty"`
	// Retryable reports whether the request may be retried. On a not_committed failure the whole
	// batch can be resent; on committed_partial only rows after RowsAppended should be resent.
	Retryable bool    `json:"retryable"`
	Error     *string `json:"error"`
}

// Committed reports whether the response describes a fully committed batch.
func (r AppendResponse) Committed() bool {
	return r.Error == nil && (r.Status == "" || r.Status == AppendStatusCommitted)
}

// RetryBoundary returns the number of leading rows the caller must skip when retrying the same
// batch. On a not_committed failure nothing was written, so the boundary is zero and the whole batch
// can be resent. On committed_partial the first RowsAppended rows are already durable and must be
// skipped to avoid duplicates. On success there is nothing to retry.
func (r AppendResponse) RetryBoundary() int64 {
	if r.Status == AppendStatusCommittedPartial {
		return r.RowsAppended
	}
	return 0
}
