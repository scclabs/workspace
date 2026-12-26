/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package harbor

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestClientSyncProjectPolicies(t *testing.T) {
	var (
		autoScanVal     string
		immutRules      = []immutableTagRule{{ID: 1, TagSelectors: []immutableSelector{{Pattern: "old-*"}}}}
		deletedImmutIDs []int64
		createdImmut    []string
		retentionID     int64
		lastRetention   retentionPolicy
	)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/api/v2.0/projects/team-a":
			var upd projectMetadataUpdate
			if err := json.NewDecoder(r.Body).Decode(&upd); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			autoScanVal = upd.Metadata["auto_scan"]
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v2.0/projects/team-a":
			meta := map[string]string{}
			if retentionID > 0 {
				meta["retention_id"] = strconv.FormatInt(retentionID, 10)
			}
			_ = json.NewEncoder(w).Encode(projectDetail{ProjectID: 7, Metadata: meta})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v2.0/projects/team-a/immutabletagrules":
			_ = json.NewEncoder(w).Encode(immutRules)

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v2.0/projects/team-a/immutabletagrules/"):
			id, _ := strconv.ParseInt(strings.TrimPrefix(r.URL.Path, "/api/v2.0/projects/team-a/immutabletagrules/"), 10, 64)
			deletedImmutIDs = append(deletedImmutIDs, id)
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/projects/team-a/immutabletagrules":
			var rule immutableTagRule
			_ = json.NewDecoder(r.Body).Decode(&rule)
			if len(rule.TagSelectors) > 0 {
				createdImmut = append(createdImmut, rule.TagSelectors[0].Pattern)
			}
			w.WriteHeader(http.StatusCreated)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/retentions":
			_ = json.NewDecoder(r.Body).Decode(&lastRetention)
			retentionID = 55
			w.WriteHeader(http.StatusCreated)

		case r.Method == http.MethodPut && r.URL.Path == "/api/v2.0/retentions/55":
			_ = json.NewDecoder(r.Body).Decode(&lastRetention)
			w.WriteHeader(http.StatusOK)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	hc, err := NewClient(Config{URL: ts.URL, AllowInsecureHTTP: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	autoScan := true
	keepCount := int32(10)
	keepDays := int32(30)
	err = hc.SyncProjectPolicies(context.Background(), 7, "team-a", ProjectPolicies{
		AutoScan:             &autoScan,
		ImmutableTagPatterns: []string{"v*", "release-*"},
		TagRetention: &TagRetentionPolicy{
			KeepLastCount:     &keepCount,
			KeepDays:          &keepDays,
			ExcludeTagPattern: "prod-*",
		},
	})
	if err != nil {
		t.Fatalf("SyncProjectPolicies create: %v", err)
	}
	if autoScanVal != "true" {
		t.Fatalf("auto_scan = %q, want true", autoScanVal)
	}
	if len(deletedImmutIDs) != 1 || deletedImmutIDs[0] != 1 {
		t.Fatalf("expected stale immutable rule 1 deleted, got %v", deletedImmutIDs)
	}
	if len(createdImmut) != 2 || createdImmut[0] != "v*" || createdImmut[1] != "release-*" {
		t.Fatalf("unexpected created immutable rules: %v", createdImmut)
	}
	// BUG-04: ExcludeTagPattern must emit a dedicated always-retain rule (plus the
	// keepLastCount and keepDays retain rules matching "**") so Harbor's algorithm="or"
	// retains matching release tags instead of deleting them.
	if len(lastRetention.Rules) != 3 || lastRetention.Trigger.Settings["cron"] != defaultRetentionSchedule {
		t.Fatalf("unexpected retention policy (want 3 rules incl. always-retain for prod-*): %+v", lastRetention)
	}
	if lastRetention.Rules[0].TagSelectors[0].Decoration != "matches" || lastRetention.Rules[0].TagSelectors[0].Pattern != "**" {
		t.Fatalf("rule 0 should retain matching **, got %+v", lastRetention.Rules[0])
	}
	if lastRetention.Rules[2].Template != "always" || lastRetention.Rules[2].Action != "retain" ||
		lastRetention.Rules[2].TagSelectors[0].Decoration != "matches" || lastRetention.Rules[2].TagSelectors[0].Pattern != "prod-*" {
		t.Fatalf("rule 2 should be always-retain matches prod-*, got %+v", lastRetention.Rules[2])
	}

	// Second call updates existing retention policy via PUT /retentions/55.
	keepCount2 := int32(5)
	err = hc.SyncProjectPolicies(context.Background(), 7, "team-a", ProjectPolicies{
		TagRetention: &TagRetentionPolicy{
			KeepLastCount: &keepCount2,
			Schedule:      "0 0 3 * * *",
		},
	})
	if err != nil {
		t.Fatalf("SyncProjectPolicies update: %v", err)
	}
	if lastRetention.ID != 55 || lastRetention.Trigger.Settings["cron"] != "0 0 3 * * *" {
		t.Fatalf("expected updated retention 55, got %+v", lastRetention)
	}
}

func TestNewClientWithCustomCAFile(t *testing.T) {
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2.0/projects/team-tls" {
			_ = json.NewEncoder(w).Encode(harborProject{ProjectID: 1, Name: "team-tls"})
			return
		}
		if r.URL.Path == "/api/v2.0/labels" {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()

	// Without CAFile or Insecure, TLS verification against self-signed test server fails.
	hcFail, err := NewClient(Config{URL: ts.URL})
	if err != nil {
		t.Fatalf("NewClient default TLS: %v", err)
	}
	if _, _, err := hcFail.ProjectOwner(context.Background(), "team-tls"); err == nil {
		t.Fatal("expected untrusted self-signed cert to fail without CAFile")
	}

	// Write server cert PEM into temp CA file and verify client trusts it.
	caPath := filepath.Join(t.TempDir(), "harbor-ca.crt")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw})
	if err := os.WriteFile(caPath, pemBytes, 0o600); err != nil {
		t.Fatalf("write ca file: %v", err)
	}
	hcOK, err := NewClient(Config{URL: ts.URL, CAFile: caPath})
	if err != nil {
		t.Fatalf("NewClient with CAFile: %v", err)
	}
	_, found, err := hcOK.ProjectOwner(context.Background(), "team-tls")
	if err != nil || !found {
		t.Fatalf("expected trusted custom CA to succeed, got found=%v err=%v", found, err)
	}

	// Invalid CA file returns clear error.
	badCA := filepath.Join(t.TempDir(), "bad.crt")
	if err := os.WriteFile(badCA, []byte("not-a-pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewClient(Config{URL: ts.URL, CAFile: badCA}); err == nil {
		t.Fatal("expected invalid CA bundle to fail")
	}
}

func TestClientSyncProjectPoliciesClearAutoScanAndRetention404Fallback(t *testing.T) {
	var (
		autoScanCalls []string
		putCalls      int
		postPayloads  []retentionPolicy
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/api/v2.0/projects/team-clear":
			var upd projectMetadataUpdate
			_ = json.NewDecoder(r.Body).Decode(&upd)
			autoScanCalls = append(autoScanCalls, upd.Metadata["auto_scan"])
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v2.0/retentions/999":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPut && r.URL.Path == "/api/v2.0/retentions/999":
			putCalls++
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v2.0/retentions":
			var p retentionPolicy
			_ = json.NewDecoder(r.Body).Decode(&p)
			postPayloads = append(postPayloads, p)
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	hc, err := NewClient(Config{URL: ts.URL, AllowInsecureHTTP: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// 1. ClearAutoScan with CurrentAutoScan=false is a no-op; with CurrentAutoScan=true (or nil) resets to false.
	curFalse := false
	if err := hc.SyncProjectPolicies(context.Background(), 9, "team-clear", ProjectPolicies{
		ClearAutoScan:   true,
		CurrentAutoScan: &curFalse,
	}); err != nil {
		t.Fatalf("SyncProjectPolicies ClearAutoScan noop: %v", err)
	}
	if len(autoScanCalls) != 0 {
		t.Fatalf("expected 0 auto_scan PUT calls when already false, got %v", autoScanCalls)
	}

	curTrue := true
	staleRetID := int64(999)
	keep := int32(3)
	if err := hc.SyncProjectPolicies(context.Background(), 9, "team-clear", ProjectPolicies{
		ClearAutoScan:      true,
		CurrentAutoScan:    &curTrue,
		CurrentRetentionID: &staleRetID,
		TagRetention:       &TagRetentionPolicy{KeepLastCount: &keep},
	}); err != nil {
		t.Fatalf("SyncProjectPolicies ClearAutoScan + 404 retention fallback: %v", err)
	}
	if len(autoScanCalls) != 1 || autoScanCalls[0] != "false" {
		t.Fatalf("expected auto_scan PUT false, got %v", autoScanCalls)
	}
	if putCalls != 1 || len(postPayloads) != 1 || postPayloads[0].ID != 0 {
		t.Fatalf("expected PUT 404 to fall back to POST with ID=0; putCalls=%d postPayloads=%+v", putCalls, postPayloads)
	}
}
