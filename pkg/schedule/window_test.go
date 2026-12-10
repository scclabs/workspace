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

package schedule

import (
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

func mustLocation(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatalf("load location %s: %v", name, err)
	}
	return loc
}

func window(name, cron, duration, tz string) v1.QuotaScheduleWindow {
	d, err := time.ParseDuration(duration)
	if err != nil {
		panic(err)
	}
	return v1.QuotaScheduleWindow{
		Name:     name,
		Cron:     cron,
		Duration: metav1.Duration{Duration: d},
		Timezone: tz,
	}
}

func TestParseCronValid(t *testing.T) {
	cases := []struct {
		expr    string
		at      time.Time
		matches bool
	}{
		{"0 9 * * 1-5", time.Date(2026, time.March, 2, 9, 0, 0, 0, time.UTC), true},  // Monday 09:00
		{"0 9 * * 1-5", time.Date(2026, time.March, 2, 9, 1, 0, 0, time.UTC), false}, // Monday 09:01
		{"0 9 * * 1-5", time.Date(2026, time.March, 7, 9, 0, 0, 0, time.UTC), false}, // Saturday
		{"*/15 * * * *", time.Date(2026, time.March, 7, 0, 45, 0, 0, time.UTC), true},
		{"*/15 * * * *", time.Date(2026, time.March, 7, 0, 44, 0, 0, time.UTC), false},
		{"5-10/2 * * * *", time.Date(2026, time.March, 7, 1, 5, 0, 0, time.UTC), true},
		{"5-10/2 * * * *", time.Date(2026, time.March, 7, 1, 6, 0, 0, time.UTC), false},
		{"0 0 1 jan *", time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC), true},
		{"0 0 * * 7", time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC), true}, // Sunday via 7
		{"0 0 * * sun", time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC), true},
		{"0 0 13 * 5", time.Date(2026, time.March, 13, 0, 0, 0, 0, time.UTC), true}, // DOM or DOW (Friday 13th)
		{"0 0 13 * 5", time.Date(2026, time.March, 6, 0, 0, 0, 0, time.UTC), true},  // Friday but not 13th
		{"0 0 13 * 5", time.Date(2026, time.March, 14, 0, 0, 0, 0, time.UTC), false},
		{"0 12 * * *", time.Date(2026, time.March, 14, 12, 0, 0, 0, time.UTC), true},
	}
	for _, tc := range cases {
		cron, err := ParseCron(tc.expr)
		if err != nil {
			t.Fatalf("ParseCron(%q): %v", tc.expr, err)
		}
		if got := cron.Matches(tc.at, time.UTC); got != tc.matches {
			t.Errorf("ParseCron(%q).Matches(%s) = %v, want %v", tc.expr, tc.at, got, tc.matches)
		}
	}
}

func TestParseCronInvalid(t *testing.T) {
	for _, expr := range []string{
		"",
		"* * * *",
		"* * * * * *",
		"60 * * * *",
		"* 24 * * *",
		"* * 0 * *",
		"* * * 13 *",
		"* * * * 8",
		"5-1 * * * *",
		"*/0 * * * *",
		"a * * * *",
	} {
		if _, err := ParseCron(expr); err == nil {
			t.Errorf("ParseCron(%q) expected error, got nil", expr)
		} else if !errors.Is(err, ErrInvalidCron) {
			t.Errorf("ParseCron(%q) error = %v, want ErrInvalidCron", expr, err)
		}
	}
}

func TestActiveWindowUsesTimezoneAndDuration(t *testing.T) {
	tz := mustLocation(t, "Asia/Shanghai")
	// 2026-03-02 is a Monday. 10:30 Shanghai == 02:30 UTC.
	now := time.Date(2026, time.March, 2, 10, 30, 0, 0, tz)
	windows := []v1.QuotaScheduleWindow{
		window("weekday-boost", "0 9 * * 1-5", "12h", "Asia/Shanghai"),
	}
	active, ok := ActiveWindow(windows, now)
	if !ok || active == nil || active.Name != "weekday-boost" {
		t.Fatalf("ActiveWindow = %v, %v; want weekday-boost active", active, ok)
	}

	// 20:59 Shanghai is still inside the 09:00 + 12h window; 21:00 is not.
	if _, ok := ActiveWindow(windows, time.Date(2026, time.March, 2, 20, 59, 0, 0, tz)); !ok {
		t.Fatal("expected window active at 20:59 Shanghai")
	}
	if _, ok := ActiveWindow(windows, time.Date(2026, time.March, 2, 21, 0, 0, 0, tz)); ok {
		t.Fatal("expected window inactive at 21:00 Shanghai")
	}
	// The same UTC instant is outside the window only because of the time zone:
	// 02:30 UTC Monday is 10:30 Shanghai (active), 12:30 UTC is 20:30 Shanghai (active),
	// 23:30 UTC Monday is 07:30 Tuesday Shanghai (inactive).
	if _, ok := ActiveWindow(windows, time.Date(2026, time.March, 2, 23, 30, 0, 0, time.UTC)); ok {
		t.Fatal("expected window inactive at 23:30 UTC (07:30 Tuesday Shanghai)")
	}
}

func TestActiveWindowUnknownTimezoneFallsBackToUTC(t *testing.T) {
	windows := []v1.QuotaScheduleWindow{
		window("bad-tz", "0 9 * * *", "1h", "Mars/Olympus_Mons"),
	}
	now := time.Date(2026, time.March, 2, 9, 30, 0, 0, time.UTC)
	if _, ok := ActiveWindow(windows, now); !ok {
		t.Fatal("expected UTC fallback window active at 09:30 UTC")
	}
}

func TestActiveWindowFirstDeclarationWins(t *testing.T) {
	now := time.Date(2026, time.March, 2, 10, 0, 0, 0, time.UTC)
	windows := []v1.QuotaScheduleWindow{
		window("second", "0 9 * * *", "4h", "UTC"),
		window("first", "0 8 * * *", "4h", "UTC"),
	}
	active, ok := ActiveWindow(windows, now)
	if !ok || active.Name != "second" {
		t.Fatalf("ActiveWindow = %v, want declaration-order winner second", active)
	}
}

func TestActiveWindowSkipsInvalidCron(t *testing.T) {
	now := time.Date(2026, time.March, 2, 10, 0, 0, 0, time.UTC)
	windows := []v1.QuotaScheduleWindow{
		window("broken", "not a cron", "4h", "UTC"),
		window("valid", "0 9 * * *", "4h", "UTC"),
	}
	active, ok := ActiveWindow(windows, now)
	if !ok || active.Name != "valid" {
		t.Fatalf("ActiveWindow = %v, want valid", active)
	}
	if _, ok := ActiveWindow([]v1.QuotaScheduleWindow{windows[0]}, now); ok {
		t.Fatal("expected no active window for invalid cron")
	}
}

func TestNextTransition(t *testing.T) {
	tz := mustLocation(t, "Asia/Shanghai")
	windows := []v1.QuotaScheduleWindow{
		window("weekday-boost", "0 9 * * 1-5", "12h", "Asia/Shanghai"),
	}

	// Active window: next transition is its 21:00 Shanghai end.
	next, ok := NextTransition(windows, time.Date(2026, time.March, 2, 10, 30, 0, 0, tz))
	if !ok {
		t.Fatal("expected a transition")
	}
	want := time.Date(2026, time.March, 2, 21, 0, 0, 0, tz)
	if !next.Equal(want) {
		t.Fatalf("NextTransition = %s, want %s", next, want)
	}

	// Inactive window on Friday evening: next start is Saturday? No — cron is 1-5,
	// so the next firing after Friday 22:00 is Monday 09:00.
	next, ok = NextTransition(windows, time.Date(2026, time.March, 6, 22, 0, 0, 0, tz))
	if !ok {
		t.Fatal("expected a transition")
	}
	want = time.Date(2026, time.March, 9, 9, 0, 0, 0, tz)
	if !next.Equal(want) {
		t.Fatalf("NextTransition = %s, want %s", next, want)
	}

	if _, ok := NextTransition(nil, time.Now()); ok {
		t.Fatal("expected no transition for empty schedules")
	}
}

func TestNextTransitionPrefersEarliestAcrossWindows(t *testing.T) {
	now := time.Date(2026, time.March, 2, 9, 30, 0, 0, time.UTC)
	windows := []v1.QuotaScheduleWindow{
		window("night", "0 22 * * *", "8h", "UTC"),
		window("day", "0 9 * * *", "2h", "UTC"),
	}
	next, ok := NextTransition(windows, now)
	if !ok {
		t.Fatal("expected a transition")
	}
	want := time.Date(2026, time.March, 2, 11, 0, 0, 0, time.UTC) // day window ends
	if !next.Equal(want) {
		t.Fatalf("NextTransition = %s, want %s", next, want)
	}
}

func TestNextTransitionForQueues(t *testing.T) {
	now := time.Date(2026, time.March, 2, 9, 30, 0, 0, time.UTC)
	queues := []v1.NamespaceQueue{
		{Spec: v1.NamespaceQueueSpec{WorkspaceComputeSpec: v1.WorkspaceComputeSpec{Schedules: []v1.QuotaScheduleWindow{
			window("a", "0 9 * * *", "2h", "UTC"),
		}}}},
		{Spec: v1.NamespaceQueueSpec{WorkspaceComputeSpec: v1.WorkspaceComputeSpec{Schedules: []v1.QuotaScheduleWindow{
			window("b", "0 9 * * *", "1h", "UTC"),
		}}}},
		{Spec: v1.NamespaceQueueSpec{}},
	}
	next, ok := NextTransitionForQueues(queues, now)
	if !ok {
		t.Fatal("expected a transition")
	}
	want := time.Date(2026, time.March, 2, 10, 0, 0, 0, time.UTC)
	if !next.Equal(want) {
		t.Fatalf("NextTransitionForQueues = %s, want %s", next, want)
	}
}

func TestActiveScheduleName(t *testing.T) {
	now := time.Date(2026, time.March, 2, 10, 0, 0, 0, time.UTC)
	windows := []v1.QuotaScheduleWindow{window("boost", "0 9 * * *", "4h", "UTC")}
	if got := ActiveScheduleName(windows, now); got != "boost" {
		t.Fatalf("ActiveScheduleName = %q, want boost", got)
	}
	if got := ActiveScheduleName(nil, now); got != "" {
		t.Fatalf("ActiveScheduleName(nil) = %q, want empty", got)
	}
}

func TestCompileWindowErrors(t *testing.T) {
	if _, err := CompileWindow(nil); err == nil {
		t.Fatal("expected error for nil window")
	}
	bad := &v1.QuotaScheduleWindow{Name: "bad", Cron: "0 9 * *", Duration: metav1.Duration{Duration: time.Hour}}
	if _, err := CompileWindow(bad); err == nil {
		t.Fatal("expected error for invalid cron")
	}
	zero := &v1.QuotaScheduleWindow{Name: "zero", Cron: "0 9 * * *"}
	if _, err := CompileWindow(zero); err == nil {
		t.Fatal("expected error for zero duration")
	}
	if _, err := Compile([]v1.QuotaScheduleWindow{*bad}); err == nil {
		t.Fatal("expected Compile to fail on invalid window")
	}
	compiled, err := Compile([]v1.QuotaScheduleWindow{window("ok", "0 9 * * *", "1h", "")})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if len(compiled) != 1 || compiled[0].Name != "ok" || compiled[0].Location != time.UTC {
		t.Fatalf("unexpected compiled windows: %+v", compiled)
	}
}

func TestActiveAtAcrossDSTRules(t *testing.T) {
	// Europe/Berlin springs forward on 2026-03-29 at 02:00.
	tz := mustLocation(t, "Europe/Berlin")
	windows := []v1.QuotaScheduleWindow{window("dst", "0 1 * * *", "2h", "Europe/Berlin")}
	now := time.Date(2026, time.March, 29, 2, 30, 0, 0, tz)
	active, ok := ActiveWindow(windows, now)
	if !ok || active.Name != "dst" {
		t.Fatalf("expected dst window active across spring-forward, got %v %v", active, ok)
	}
}

func TestWindowActiveAtBoundaryIsExclusiveAtEnd(t *testing.T) {
	w, err := CompileWindow(&v1.QuotaScheduleWindow{
		Name:     "daily",
		Cron:     "0 9 * * *",
		Duration: metav1.Duration{Duration: 2 * time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, time.March, 2, 9, 0, 0, 0, time.UTC)
	if ends, ok := w.ActiveAt(base); !ok || !ends.Equal(base.Add(2*time.Hour)) {
		t.Fatalf("ActiveAt(start) = %s, %v; want %s, true", ends, ok, base.Add(2*time.Hour))
	}
	if _, ok := w.ActiveAt(base.Add(2 * time.Hour)); ok {
		t.Fatal("expected window inactive at its exclusive end")
	}
}
