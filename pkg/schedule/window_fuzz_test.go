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

// FuzzParseCron asserts parsing is total: any input either returns an error or
// yields a Crontab whose evaluation never panics and is deterministic.
func FuzzParseCron(f *testing.F) {
	seeds := []string{
		"0 9 * * 1-5",
		"*/15 * * * *",
		"0 0 29 2 *",
		"0 0 * * 7",
		"5,10 1-3 * jan-mar mon",
		"0 0 31 2 *",
		"",
		"* * *",
		"60 * * * *",
		"0 24 * * *",
		"*/0 * * * *",
		"a b c d e",
		"0 0 0 * *",
		"1-0 * * * *",
		"0 0 * * mon-fri/2",
		"0 0 * * * *",
	}
	for _, seed := range seeds {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, expr string) {
		cron, err := ParseCron(expr)
		if err != nil {
			if !errors.Is(err, ErrInvalidCron) {
				t.Fatalf("ParseCron(%q) error %v does not wrap ErrInvalidCron", expr, err)
			}
			return
		}
		at := time.Date(2026, time.March, 2, 9, 0, 0, 0, time.UTC)
		matches := cron.Matches(at, time.UTC)
		if again := cron.Matches(at, time.UTC); again != matches {
			t.Fatalf("ParseCron(%q) is not deterministic", expr)
		}
		if next, ok := cron.nextAfter(at, time.UTC); ok && !next.After(at) {
			t.Fatalf("ParseCron(%q) returned non-future firing %v", expr, next)
		}
		if prev, ok := cron.previousAtOrBefore(at, time.UTC, 400); ok && prev.After(at) {
			t.Fatalf("ParseCron(%q) returned future previous firing %v", expr, prev)
		}
	})
}

// FuzzActiveWindow asserts window resolution is total and bounded: compiling a
// window never panics, termination is guaranteed by the bounded day search, and
// any reported active window is internally consistent.
func FuzzActiveWindow(f *testing.F) {
	type seed struct {
		cron       string
		tz         string
		durationNs int64
		atUnix     int64
	}
	seeds := []seed{
		{"0 9 * * 1-5", "America/New_York", int64(time.Hour), time.Date(2026, 3, 9, 13, 0, 0, 0, time.UTC).Unix()},
		{"0 0 29 2 *", "UTC", int64(24 * time.Hour), time.Date(2028, 2, 29, 12, 0, 0, 0, time.UTC).Unix()},
		{"30 1 * * *", "America/New_York", int64(30 * time.Minute), time.Date(2026, 11, 1, 5, 45, 0, 0, time.UTC).Unix()},
		{"0 0 1 1 *", "UTC", int64(48 * time.Hour), time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC).Unix()},
		{"* * * * *", "Asia/Shanghai", int64(0), 0},
		{"0 0 31 2 *", "UTC", int64(time.Hour), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix()},
		{"bad cron", "UTC", int64(time.Hour), 0},
		{"0 0 * * *", "Invalid/Zone", -int64(time.Hour), 0},
	}
	for _, s := range seeds {
		f.Add(s.cron, s.tz, s.durationNs, s.atUnix)
	}
	f.Fuzz(func(t *testing.T, cron, tz string, durationNs, atUnix int64) {
		// Bound both axes so one fuzz iteration stays cheap and time values stay
		// inside a range the tz database can represent.
		durationNs = clampInt64(durationNs, -72*int64(time.Hour), 72*int64(time.Hour))
		atUnix = clampInt64(atUnix, 0, time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC).Unix())

		windows := []v1.QuotaScheduleWindow{{
			Name:     "fuzz",
			Cron:     cron,
			Duration: metav1.Duration{Duration: time.Duration(durationNs)},
			Timezone: tz,
		}}
		now := time.Unix(atUnix, 0).UTC()

		// Must never panic or loop; a returned window must actually be active.
		if active, ok := ActiveWindow(windows, now); ok {
			if active == nil {
				t.Fatal("ActiveWindow reported active with a nil window")
			}
			compiled, err := CompileWindow(active)
			if err != nil {
				t.Fatalf("ActiveWindow returned an uncompilable window: %v", err)
			}
			ends, activeNow := compiled.ActiveAt(now)
			if !activeNow || !ends.After(now) {
				t.Fatalf("ActiveWindow returned %q which is not active at %v", active.Name, now)
			}
		}

		// A transition, when found, must be strictly in the future.
		if next, ok := NextTransition(windows, now); ok && !next.After(now) {
			t.Fatalf("NextTransition returned %v, not after %v", next, now)
		}
	})
}

func clampInt64(v, lo, hi int64) int64 {
	return max(lo, min(v, hi))
}

func TestActiveWindowLeapDay(t *testing.T) {
	schedules := []v1.QuotaScheduleWindow{window("leap", "0 0 29 2 *", "24h", "UTC")}

	if _, ok := ActiveWindow(schedules, time.Date(2028, time.February, 29, 12, 0, 0, 0, time.UTC)); !ok {
		t.Fatal("window must be active on a leap day")
	}
	if _, ok := ActiveWindow(schedules, time.Date(2027, time.February, 28, 12, 0, 0, 0, time.UTC)); ok {
		t.Fatal("window must not be active on a non-leap February")
	}
	// A leap-day-only cron must terminate, not hang, across a 4-year gap.
	if _, ok := NextTransition(schedules, time.Date(2028, time.March, 1, 0, 0, 0, 0, time.UTC)); ok {
		// The next firing is 2032 and lies outside the bounded search; either
		// outcome is acceptable as long as the call returns.
		_ = ok
	}
}

func TestActiveWindowDSTSpringForward(t *testing.T) {
	loc := mustLocation(t, "America/New_York")
	schedules := []v1.QuotaScheduleWindow{window("daily-9am", "0 9 * * *", "1h", "America/New_York")}
	compiled, err := CompileWindow(&schedules[0])
	if err != nil {
		t.Fatalf("CompileWindow: %v", err)
	}

	// 2026-03-08 is the spring-forward day; 09:00 EDT is 13:00 UTC.
	now := time.Date(2026, time.March, 8, 13, 30, 0, 0, time.UTC)
	ends, ok := compiled.ActiveAt(now)
	if !ok {
		t.Fatalf("window must stay active across the DST transition at %v", now)
	}
	wantEnd := time.Date(2026, time.March, 8, 14, 0, 0, 0, time.UTC)
	if !ends.Equal(wantEnd) {
		t.Fatalf("window ends = %v, want %v", ends, wantEnd)
	}
	if loc.String() != "America/New_York" {
		t.Fatalf("location = %s", loc)
	}

	// The next firing must be the following local day, still 09:00 EDT.
	next, ok := compiled.NextFiring(now)
	if !ok {
		t.Fatal("expected a next firing")
	}
	wantNext := time.Date(2026, time.March, 9, 13, 0, 0, 0, time.UTC)
	if !next.Equal(wantNext) {
		t.Fatalf("next firing = %v (%v), want %v", next, next.UTC(), wantNext)
	}
}

func TestActiveWindowDSTFallBack(t *testing.T) {
	schedules := []v1.QuotaScheduleWindow{window("1:30am", "30 1 * * *", "30m", "America/New_York")}
	compiled, err := CompileWindow(&schedules[0])
	if err != nil {
		t.Fatalf("CompileWindow: %v", err)
	}

	// 2026-11-01 repeats 01:00-02:00; the first 01:30 is EDT (05:30 UTC).
	first := time.Date(2026, time.November, 1, 5, 45, 0, 0, time.UTC)
	ends, ok := compiled.ActiveAt(first)
	if !ok {
		t.Fatalf("window must be active in the first 01:30 occurrence at %v", first)
	}
	wantEnd := time.Date(2026, time.November, 1, 6, 0, 0, 0, time.UTC)
	if !ends.Equal(wantEnd) {
		t.Fatalf("window ends = %v, want %v", ends, wantEnd)
	}

	// The repeated hour must resolve deterministically without panicking.
	second := time.Date(2026, time.November, 1, 6, 15, 0, 0, time.UTC)
	if _, active := compiled.ActiveAt(second); active {
		t.Fatalf("ambiguous repeated hour resolved as active at %v", second)
	}
}

func TestActiveWindowCrossesNewYear(t *testing.T) {
	schedules := []v1.QuotaScheduleWindow{window("new-year", "0 0 1 1 *", "48h", "UTC")}

	if _, ok := ActiveWindow(schedules, time.Date(2026, time.December, 31, 23, 59, 0, 0, time.UTC)); ok {
		t.Fatal("window must not be active before New Year")
	}
	now := time.Date(2027, time.January, 1, 12, 0, 0, 0, time.UTC)
	compiled, err := CompileWindow(&schedules[0])
	if err != nil {
		t.Fatalf("CompileWindow: %v", err)
	}
	ends, ok := compiled.ActiveAt(now)
	if !ok {
		t.Fatalf("window must be active at %v", now)
	}
	wantEnd := time.Date(2027, time.January, 3, 0, 0, 0, 0, time.UTC)
	if !ends.Equal(wantEnd) {
		t.Fatalf("window ends = %v, want %v", ends, wantEnd)
	}
	if next, ok := compiled.NextFiring(now); ok && !next.Equal(time.Date(2028, time.January, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("next firing = %v", next)
	}
}

func TestInvalidCronExpressionsRejected(t *testing.T) {
	for _, expr := range []string{
		"",
		"* * *",
		"60 * * * *",
		"0 24 * * *",
		"0 0 32 * *",
		"0 0 * 13 *",
		"*/0 * * * *",
		"a b c d e",
		"0 0 * * mon-",
		"1-0 * * * *",
	} {
		if _, err := ParseCron(expr); !errors.Is(err, ErrInvalidCron) {
			t.Fatalf("ParseCron(%q) err = %v, want ErrInvalidCron", expr, err)
		}
		if _, err := CompileWindow(&v1.QuotaScheduleWindow{
			Name:     "bad",
			Cron:     expr,
			Duration: metav1.Duration{Duration: time.Hour},
		}); err == nil {
			t.Fatalf("CompileWindow(%q) must fail", expr)
		}
	}

	// An invalid window is skipped, never fatal, and never activates.
	schedules := []v1.QuotaScheduleWindow{
		window("bad", "not a cron", "1h", "UTC"),
		window("good", "0 0 * * *", "1h", "UTC"),
	}
	if got, ok := ActiveWindow(schedules, time.Date(2026, time.March, 2, 0, 30, 0, 0, time.UTC)); !ok || got.Name != "good" {
		t.Fatalf("ActiveWindow = %v, %v; want good window", got, ok)
	}
}

func TestNeverMatchingCronTerminates(t *testing.T) {
	// February 31 never exists: every search path must terminate with "not found".
	cron, err := ParseCron("0 0 31 2 *")
	if err != nil {
		t.Fatalf("ParseCron: %v", err)
	}
	now := time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC)
	if _, ok := cron.nextAfter(now, time.UTC); ok {
		t.Fatal("February 31 must never fire")
	}
	if _, ok := cron.previousAtOrBefore(now, time.UTC, 400); ok {
		t.Fatal("February 31 must never have fired")
	}
}
