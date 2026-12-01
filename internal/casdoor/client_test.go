// Copyright 2026 The Casdoor Authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package casdoor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestIsUnreachableClassifiesHTTPStatusAndTransportErrors(t *testing.T) {
	if IsUnreachable(nil) {
		t.Fatal("nil error must not be unreachable")
	}

	serverError := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"error","msg":"down"}`))
	}))
	defer serverError.Close()
	client := NewClient(serverError.URL, "id", "secret")
	_, err := client.GetObject(context.Background(), KindOrganization, "admin/x")
	if err == nil {
		t.Fatal("expected an error for HTTP 503")
	}
	if !IsUnreachable(err) {
		t.Fatalf("HTTP 503 must classify as unreachable, got %v", err)
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected *HTTPError with status 503, got %T %v", err, err)
	}
	if !strings.Contains(err.Error(), "HTTP 503") {
		t.Fatalf("error message must keep the HTTP status for readable conditions, got %q", err.Error())
	}

	rejected := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"status":"error","msg":"Unauthorized operation"}`))
	}))
	defer rejected.Close()
	rejectedClient := NewClient(rejected.URL, "id", "wrong")
	_, err = rejectedClient.GetObject(context.Background(), KindOrganization, "admin/x")
	if err == nil {
		t.Fatal("expected an error for HTTP 401")
	}
	if IsUnreachable(err) {
		t.Fatalf("HTTP 401 is a rejected request, not an unreachable instance: %v", err)
	}

	closed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	closedClient := NewClient(closedURL, "id", "secret")
	_, err = closedClient.GetObject(context.Background(), KindOrganization, "admin/x")
	if err == nil {
		t.Fatal("expected a transport error against a closed server")
	}
	if !IsUnreachable(err) {
		t.Fatalf("connection failure must classify as unreachable, got %v", err)
	}

	// A Casdoor business error carried in a 200 response is not an availability problem.
	business := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"error","msg":"password or code is incorrect","data":null}`))
	}))
	defer business.Close()
	businessClient := NewClient(business.URL, "id", "secret")
	_, err = businessClient.GetObject(context.Background(), KindOrganization, "admin/x")
	if err == nil {
		t.Fatal("expected a business error")
	}
	if IsUnreachable(err) {
		t.Fatalf("a 200 status=error business failure must not classify as unreachable: %v", err)
	}
}
