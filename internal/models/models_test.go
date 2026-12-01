package models

import (
	"encoding/json"
	"testing"
	"time"
)

func TestLoan_Status(t *testing.T) {
	now := time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name string
		loan Loan
		want LoanStatus
	}{
		{
			name: "active — due in the future, not returned",
			loan: Loan{DueAt: now.Add(24 * time.Hour)},
			want: LoanStatusActive,
		},
		{
			name: "overdue — due date passed, not returned",
			loan: Loan{DueAt: now.Add(-24 * time.Hour)},
			want: LoanStatusOverdue,
		},
		{
			name: "returned — takes priority even if due date has passed",
			loan: Loan{DueAt: now.Add(-24 * time.Hour), ReturnedAt: &now},
			want: LoanStatusReturned,
		},
		{
			name: "returned — takes priority even if still within the due window",
			loan: Loan{DueAt: now.Add(24 * time.Hour), ReturnedAt: &now},
			want: LoanStatusReturned,
		},
		{
			name: "boundary — due exactly now is not yet overdue",
			loan: Loan{DueAt: now},
			want: LoanStatusActive,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.loan.Status(now); got != tc.want {
				t.Errorf("Status() = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestLoan_MarshalJSON_IncludesDerivedStatus(t *testing.T) {
	l := Loan{ID: 1, BookID: 2, BorrowerID: 3, DueAt: time.Now().Add(24 * time.Hour)}

	data, err := json.Marshal(l)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("output isn't valid JSON: %v", err)
	}
	if decoded["status"] != "active" {
		t.Errorf("expected marshaled status=active, got %+v", decoded["status"])
	}
	if _, ok := decoded["id"]; !ok {
		t.Error("expected the embedded Loan fields (id) to still be present alongside status")
	}

	returnedAt := time.Now()
	l.ReturnedAt = &returnedAt
	data, err = json.Marshal(l)
	if err != nil {
		t.Fatalf("Marshal (returned) failed: %v", err)
	}
	decoded = nil
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("output isn't valid JSON: %v", err)
	}
	if decoded["status"] != "returned" {
		t.Errorf("expected marshaled status=returned once ReturnedAt is set, got %+v", decoded["status"])
	}
}
