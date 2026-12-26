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
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	defaultRetentionSchedule = "0 0 2 * * *"
	harborSelectorKind       = "doublestar"
	harborScopeProject       = "project"
	harborActionRetain       = "retain"
)

type projectMetadataUpdate struct {
	Metadata map[string]string `json:"metadata"`
}

type immutableSelector struct {
	Kind       string `json:"kind"`
	Decoration string `json:"decoration"`
	Pattern    string `json:"pattern"`
}

type immutableTagRule struct {
	ID             int64                          `json:"id,omitempty"`
	Disabled       bool                           `json:"disabled"`
	Action         string                         `json:"action"`
	Template       string                         `json:"template"`
	TagSelectors   []immutableSelector            `json:"tag_selectors"`
	ScopeSelectors map[string][]immutableSelector `json:"scope_selectors"`
}

type retentionRule struct {
	Priority       int                            `json:"priority,omitempty"`
	Disabled       bool                           `json:"disabled"`
	Action         string                         `json:"action"`
	Template       string                         `json:"template"`
	Params         map[string]any                 `json:"params,omitempty"`
	TagSelectors   []immutableSelector            `json:"tag_selectors"`
	ScopeSelectors map[string][]immutableSelector `json:"scope_selectors"`
}

type retentionTrigger struct {
	Kind     string            `json:"kind"`
	Settings map[string]string `json:"settings,omitempty"`
}

type retentionScope struct {
	Level string `json:"level"`
	Ref   int64  `json:"ref"`
}

type retentionPolicy struct {
	ID        int64            `json:"id,omitempty"`
	Algorithm string           `json:"algorithm"`
	Rules     []retentionRule  `json:"rules"`
	Trigger   retentionTrigger `json:"trigger"`
	Scope     retentionScope   `json:"scope"`
}

type projectDetail struct {
	ProjectID int64             `json:"project_id"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

// SyncProjectPolicies reconciles optional Harbor project policies: auto_scan,
// immutable tag rules, and tag retention policy.
func (c *Client) SyncProjectPolicies(
	ctx context.Context,
	projectID int64,
	projectName string,
	policies ProjectPolicies,
) error {
	if policies.AutoScan != nil {
		if policies.CurrentAutoScan == nil || *policies.CurrentAutoScan != *policies.AutoScan {
			if err := c.syncAutoScan(ctx, projectName, *policies.AutoScan); err != nil {
				return err
			}
		}
	} else if policies.ClearAutoScan && (policies.CurrentAutoScan == nil || *policies.CurrentAutoScan) {
		if err := c.syncAutoScan(ctx, projectName, false); err != nil {
			return err
		}
	}
	if policies.ImmutableTagPatterns != nil || policies.ClearImmutableTags {
		if err := c.syncImmutableTags(ctx, projectName, policies.ImmutableTagPatterns); err != nil {
			return err
		}
	}
	if policies.TagRetention != nil || policies.ClearTagRetention {
		if err := c.syncTagRetention(ctx, projectID, projectName, policies.TagRetention, policies.CurrentRetentionID); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) syncAutoScan(ctx context.Context, projectName string, enabled bool) error {
	want := "false"
	if enabled {
		want = "true"
	}
	path := projectsAPIPathPrefix + url.PathEscape(projectName)
	status, body, err := c.doJSON(ctx, http.MethodPut, path, projectMetadataUpdate{
		Metadata: map[string]string{"auto_scan": want},
	})
	if err != nil {
		return fmt.Errorf("sync harbor auto_scan for %s: %w", projectName, err)
	}
	if status != http.StatusOK && status != http.StatusNoContent {
		return fmt.Errorf(
			"sync harbor auto_scan for %s: status %d: %s",
			projectName, status, sanitizeErrorBody(body),
		)
	}
	return nil
}

func (c *Client) listImmutableTagRules(ctx context.Context, basePath, projectName string) ([]immutableTagRule, error) {
	var existing []immutableTagRule
	for page := 1; page <= maxRobotListPages; page++ {
		pagePath := fmt.Sprintf("%s?page=%d&page_size=%d", basePath, page, robotListPageSize)
		status, body, err := c.doJSON(ctx, http.MethodGet, pagePath, nil)
		if err != nil {
			return nil, fmt.Errorf("list harbor immutable tag rules for %s: %w", projectName, err)
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf(
				"list harbor immutable tag rules for %s: status %d: %s",
				projectName, status, sanitizeErrorBody(body),
			)
		}
		var pageItems []immutableTagRule
		if err := json.Unmarshal(body, &pageItems); err != nil {
			return nil, fmt.Errorf("decode harbor immutable tag rules: %w", err)
		}
		existing = append(existing, pageItems...)
		if len(pageItems) < robotListPageSize {
			return existing, nil
		}
	}
	return nil, fmt.Errorf("harbor immutable tag rules for %s exceeded %d pages", projectName, maxRobotListPages)
}

const (
	decorationMatches     = "matches"
	decorationRepoMatches = "repoMatches"
)

func isManagedImmutableTagRule(r immutableTagRule) bool {
	if r.Disabled || len(r.TagSelectors) != 1 {
		return false
	}
	if r.Action != "" && r.Action != "immutable" {
		return false
	}
	if r.Template != "" && r.Template != "immutable_template" {
		return false
	}
	ts := r.TagSelectors[0]
	if ts.Decoration != "" && ts.Decoration != decorationMatches {
		return false
	}
	if len(r.ScopeSelectors) > 0 {
		repos, ok := r.ScopeSelectors["repository"]
		if !ok || len(repos) != 1 || repos[0].Pattern != "**" ||
			(repos[0].Decoration != "" && repos[0].Decoration != decorationRepoMatches) {
			return false
		}
	}
	return true
}

func (c *Client) syncImmutableTags(ctx context.Context, projectName string, patterns []string) error {
	basePath := projectsAPIPathPrefix + url.PathEscape(projectName) + "/immutabletagrules"
	existing, err := c.listImmutableTagRules(ctx, basePath, projectName)
	if err != nil {
		return err
	}
	want := make([]string, 0, len(patterns))
	wantSet := make(map[string]bool, len(patterns))
	for _, raw := range patterns {
		p := strings.TrimSpace(raw)
		if p != "" && !wantSet[p] {
			want = append(want, p)
			wantSet[p] = true
		}
	}
	have := make(map[string]bool, len(existing))
	for _, r := range existing {
		if !isManagedImmutableTagRule(r) {
			continue
		}
		pat := r.TagSelectors[0].Pattern
		if !wantSet[pat] && r.ID > 0 {
			delPath := fmt.Sprintf("%s/%d", basePath, r.ID)
			st, rb, derr := c.doJSON(ctx, http.MethodDelete, delPath, nil)
			if derr != nil {
				return fmt.Errorf("delete harbor immutable tag rule %d for %s: %w", r.ID, projectName, derr)
			}
			if st != http.StatusOK && st != http.StatusNoContent && st != http.StatusNotFound {
				return fmt.Errorf(
					"delete harbor immutable tag rule %d for %s: status %d: %s",
					r.ID, projectName, st, sanitizeErrorBody(rb),
				)
			}
			continue
		}
		have[pat] = true
	}
	for _, pat := range want {
		if have[pat] {
			continue
		}
		rule := immutableTagRule{
			Action:   "immutable",
			Template: "immutable_template",
			TagSelectors: []immutableSelector{{
				Kind:       harborSelectorKind,
				Decoration: decorationMatches,
				Pattern:    pat,
			}},
			ScopeSelectors: map[string][]immutableSelector{
				"repository": {{
					Kind:       harborSelectorKind,
					Decoration: decorationRepoMatches,
					Pattern:    "**",
				}},
			},
		}
		st, rb, rerr := c.doJSON(ctx, http.MethodPost, basePath, rule)
		if rerr != nil {
			return fmt.Errorf("create harbor immutable tag rule %q for %s: %w", pat, projectName, rerr)
		}
		if st != http.StatusCreated && st != http.StatusOK && st != http.StatusConflict {
			return fmt.Errorf(
				"create harbor immutable tag rule %q for %s: status %d: %s",
				pat, projectName, st, sanitizeErrorBody(rb),
			)
		}
	}
	return nil
}

func (c *Client) syncTagRetention(
	ctx context.Context,
	projectID int64,
	projectName string,
	pol *TagRetentionPolicy,
	knownRetentionID *int64,
) error {
	var rules []retentionRule
	if pol != nil {
		allTagsSelector := immutableSelector{
			Kind:       harborSelectorKind,
			Decoration: "matches",
			Pattern:    "**",
		}
		repoScope := map[string][]immutableSelector{
			"repository": {{
				Kind:       harborSelectorKind,
				Decoration: "repoMatches",
				Pattern:    "**",
			}},
		}
		if pol.KeepLastCount != nil && *pol.KeepLastCount > 0 {
			rules = append(rules, retentionRule{
				Action:         harborActionRetain,
				Template:       "latestPushedK",
				Params:         map[string]any{"latestPushedK": *pol.KeepLastCount},
				TagSelectors:   []immutableSelector{allTagsSelector},
				ScopeSelectors: repoScope,
			})
		}
		if pol.KeepDays != nil && *pol.KeepDays > 0 {
			rules = append(rules, retentionRule{
				Action:         harborActionRetain,
				Template:       "nDaysSinceLastPush",
				Params:         map[string]any{"nDaysSinceLastPush": *pol.KeepDays},
				TagSelectors:   []immutableSelector{allTagsSelector},
				ScopeSelectors: repoScope,
			})
		}
		// BUG-04: Harbor retention uses algorithm="or" over retain rules; tags not
		// matched by any retain rule are deleted. Protect excludeTagPattern via an
		// explicit always-retain rule rather than excluding it from the sole retain rules.
		if excl := strings.TrimSpace(pol.ExcludeTagPattern); excl != "" && len(rules) > 0 {
			rules = append(rules, retentionRule{
				Action:   harborActionRetain,
				Template: "always",
				TagSelectors: []immutableSelector{{
					Kind:       harborSelectorKind,
					Decoration: "matches",
					Pattern:    excl,
				}},
				ScopeSelectors: repoScope,
			})
		}
	}

	var retentionID int64
	var err error
	if knownRetentionID != nil {
		retentionID = *knownRetentionID
	} else {
		retentionID, err = c.projectRetentionID(ctx, projectName)
		if err != nil {
			return err
		}
	}
	if len(rules) == 0 {
		if retentionID <= 0 {
			return nil
		}
		return c.deleteRetentionPolicy(ctx, retentionID, projectName)
	}
	schedule := strings.TrimSpace(pol.Schedule)
	if schedule == "" {
		schedule = defaultRetentionSchedule
	}
	payload := retentionPolicy{
		Algorithm: "or",
		Rules:     rules,
		Trigger: retentionTrigger{
			Kind:     "Schedule",
			Settings: map[string]string{"cron": schedule},
		},
		Scope: retentionScope{
			Level: harborScopeProject,
			Ref:   projectID,
		},
	}

	if retentionID > 0 {
		payload.ID = retentionID
		path := fmt.Sprintf("/api/v2.0/retentions/%d", retentionID)
		if existing, ok, gerr := c.getRetentionPolicy(ctx, path); gerr == nil && ok && retentionPolicyEqual(existing, payload) {
			return nil
		}
		st, body, perr := c.doJSON(ctx, http.MethodPut, path, payload)
		if perr != nil {
			return fmt.Errorf("update harbor retention policy %d for %s: %w", retentionID, projectName, perr)
		}
		if st == http.StatusOK || st == http.StatusNoContent {
			return nil
		}
		if st != http.StatusNotFound {
			return fmt.Errorf(
				"update harbor retention policy %d for %s: status %d: %s",
				retentionID, projectName, st, sanitizeErrorBody(body),
			)
		}
		payload.ID = 0
	}
	st, body, perr := c.doJSON(ctx, http.MethodPost, "/api/v2.0/retentions", payload)
	if perr != nil {
		return fmt.Errorf("create harbor retention policy for %s: %w", projectName, perr)
	}
	if st != http.StatusCreated && st != http.StatusOK {
		return fmt.Errorf(
			"create harbor retention policy for %s: status %d: %s",
			projectName, st, sanitizeErrorBody(body),
		)
	}
	return nil
}

func (c *Client) deleteRetentionPolicy(ctx context.Context, retentionID int64, projectName string) error {
	path := fmt.Sprintf("/api/v2.0/retentions/%d", retentionID)
	st, body, err := c.doJSON(ctx, http.MethodDelete, path, nil)
	if err != nil {
		return fmt.Errorf("delete harbor retention policy %d for %s: %w", retentionID, projectName, err)
	}
	if st != http.StatusOK && st != http.StatusNoContent && st != http.StatusNotFound {
		return fmt.Errorf(
			"delete harbor retention policy %d for %s: status %d: %s",
			retentionID, projectName, st, sanitizeErrorBody(body),
		)
	}
	return nil
}

func (c *Client) getRetentionPolicy(ctx context.Context, path string) (retentionPolicy, bool, error) {
	st, body, err := c.doJSON(ctx, http.MethodGet, path, nil)
	if err != nil || st != http.StatusOK {
		return retentionPolicy{}, false, err
	}
	var cur retentionPolicy
	if err := json.Unmarshal(body, &cur); err != nil {
		return retentionPolicy{}, false, err
	}
	return cur, true, nil
}

func retentionPolicyEqual(a, b retentionPolicy) bool {
	if a.Algorithm != b.Algorithm || a.Trigger.Kind != b.Trigger.Kind ||
		a.Trigger.Settings["cron"] != b.Trigger.Settings["cron"] || len(a.Rules) != len(b.Rules) {
		return false
	}
	for i := range a.Rules {
		ra, rb := a.Rules[i], b.Rules[i]
		if ra.Disabled != rb.Disabled || ra.Action != rb.Action || ra.Template != rb.Template {
			return false
		}
		if fmt.Sprint(ra.Params) != fmt.Sprint(rb.Params) ||
			fmt.Sprint(ra.TagSelectors) != fmt.Sprint(rb.TagSelectors) ||
			fmt.Sprint(ra.ScopeSelectors) != fmt.Sprint(rb.ScopeSelectors) {
			return false
		}
	}
	return true
}

func (c *Client) projectRetentionID(ctx context.Context, projectName string) (int64, error) {
	status, body, err := c.doJSON(ctx, http.MethodGet, projectsAPIPathPrefix+url.PathEscape(projectName), nil)
	if err != nil {
		return 0, fmt.Errorf("get harbor project %s metadata: %w", projectName, err)
	}
	if status != http.StatusOK {
		return 0, fmt.Errorf(
			"get harbor project %s metadata: status %d: %s",
			projectName, status, sanitizeErrorBody(body),
		)
	}
	var detail projectDetail
	if err := json.Unmarshal(body, &detail); err != nil {
		return 0, fmt.Errorf("decode harbor project %s metadata: %w", projectName, err)
	}
	rawID := strings.TrimSpace(detail.Metadata["retention_id"])
	if rawID == "" {
		return 0, nil
	}
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil {
		return 0, nil
	}
	return id, nil
}
