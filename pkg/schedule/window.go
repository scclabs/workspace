// Package schedule parses standard 5-field cron expressions with IANA time zones
// and resolves QuotaSchedule tidal quota windows into the active window at a
// given instant plus the next window transition. It is dependency-free so that
// cohort and queue projection can run it inside every reconcile without a
// heavyweight cron library.
package schedule

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

// ErrInvalidCron is wrapped by cron parsing errors.
var ErrInvalidCron = errors.New("invalid cron expression")

// maxNextSearchDays bounds forward cron searches. A standard 5-field expression
// repeats at least once per calendar year, so 366 days always finds a match.
const maxNextSearchDays = 366

// Crontab is a parsed standard 5-field cron expression.
type Crontab struct {
	minutes   uint64
	hours     uint64
	daysOfMon uint64
	months    uint64
	daysOfWk  uint64
	domStar   bool
	dowStar   bool
}

// Window is a compiled QuotaScheduleWindow.
type Window struct {
	// Name is the QuotaScheduleWindow.name.
	Name string
	// Location is the resolved IANA time zone (UTC when the zone is unknown or empty).
	Location *time.Location
	// Duration is how long each firing stays active.
	Duration time.Duration
	// Cron is the parsed firing schedule.
	Cron Crontab
	// Source points at the declared window in the caller's slice.
	Source *v1.QuotaScheduleWindow
}

var monthNames = map[string]int{
	"jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
	"jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}

var weekdayNames = map[string]int{
	"sun": 0, "mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6,
}

// ParseCron parses a standard 5-field cron expression
// (minute hour day-of-month month day-of-week). Supports names for month and
// day-of-week, lists, ranges, and step values; day-of-week 7 aliases Sunday.
func ParseCron(expr string) (Crontab, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return Crontab{}, fmt.Errorf("%w %q: expected 5 fields, got %d", ErrInvalidCron, expr, len(fields))
	}
	minutes, _, err := parseField(fields[0], 0, 59, nil)
	if err != nil {
		return Crontab{}, fieldError(expr, "minute", err)
	}
	hours, _, err := parseField(fields[1], 0, 23, nil)
	if err != nil {
		return Crontab{}, fieldError(expr, "hour", err)
	}
	daysOfMon, domStar, err := parseField(fields[2], 1, 31, nil)
	if err != nil {
		return Crontab{}, fieldError(expr, "day-of-month", err)
	}
	months, _, err := parseField(fields[3], 1, 12, monthNames)
	if err != nil {
		return Crontab{}, fieldError(expr, "month", err)
	}
	daysOfWk, dowStar, err := parseField(fields[4], 0, 7, weekdayNames)
	if err != nil {
		return Crontab{}, fieldError(expr, "day-of-week", err)
	}
	if daysOfWk&(1<<7) != 0 {
		daysOfWk |= 1 << 0
	}
	return Crontab{
		minutes:   minutes,
		hours:     hours,
		daysOfMon: daysOfMon,
		months:    months,
		daysOfWk:  daysOfWk,
		domStar:   domStar,
		dowStar:   dowStar,
	}, nil
}

func fieldError(expr, field string, err error) error {
	return fmt.Errorf("%w %q: %s field: %w", ErrInvalidCron, expr, field, err)
}

func parseField(field string, minVal, maxVal int, names map[string]int) (uint64, bool, error) {
	raw := strings.TrimSpace(field)
	if raw == "" {
		return 0, false, errors.New("empty field")
	}
	star := raw == "*"
	var mask uint64
	for seg := range strings.SplitSeq(raw, ",") {
		seg = strings.TrimSpace(seg)
		if seg == "" {
			return 0, false, errors.New("empty list entry")
		}
		m, err := parseSegment(seg, minVal, maxVal, names)
		if err != nil {
			return 0, false, err
		}
		mask |= m
	}
	return mask, star, nil
}

func parseSegment(seg string, minVal, maxVal int, names map[string]int) (uint64, error) {
	body := seg
	step := 1
	if head, tail, found := strings.Cut(seg, "/"); found {
		body = head
		parsed, err := strconv.Atoi(tail)
		if err != nil || parsed <= 0 {
			return 0, fmt.Errorf("invalid step %q", tail)
		}
		step = parsed
	}

	var lo, hi int
	switch {
	case body == "*" || body == "?":
		lo, hi = minVal, maxVal
	case strings.Contains(body, "-"):
		parts := strings.SplitN(body, "-", 2)
		start, err := parseValue(parts[0], names)
		if err != nil {
			return 0, err
		}
		end, err := parseValue(parts[1], names)
		if err != nil {
			return 0, err
		}
		if start > end {
			return 0, fmt.Errorf("descending range %q", body)
		}
		lo, hi = start, end
	default:
		value, err := parseValue(body, names)
		if err != nil {
			return 0, err
		}
		lo, hi = value, value
		if step > 1 {
			// "a/step" means "from a through the field maximum every step".
			hi = maxVal
		}
	}
	if lo < minVal || hi > maxVal {
		return 0, fmt.Errorf("value out of range [%d,%d]: %q", minVal, maxVal, seg)
	}
	var mask uint64
	for v := lo; v <= hi; v += step {
		mask |= 1 << uint(v)
	}
	return mask, nil
}

func parseValue(raw string, names map[string]int) (int, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return 0, errors.New("empty value")
	}
	if names != nil {
		if v, ok := names[strings.ToLower(value)]; ok {
			return v, nil
		}
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("invalid value %q", value)
	}
	return parsed, nil
}

// Matches reports whether t (evaluated in loc) satisfies the cron expression,
// using Vixie day matching: when both day-of-month and day-of-week are
// restricted, either matching day satisfies the expression.
func (c Crontab) Matches(t time.Time, loc *time.Location) bool {
	if loc != nil {
		t = t.In(loc)
	}
	if c.minutes&(1<<uint(t.Minute())) == 0 || c.hours&(1<<uint(t.Hour())) == 0 {
		return false
	}
	return c.dayMatches(t)
}

func (c Crontab) dayMatches(t time.Time) bool {
	if c.months&(1<<uint(int(t.Month()))) == 0 {
		return false
	}
	domMatch := c.daysOfMon&(1<<uint(t.Day())) != 0
	dowMatch := c.daysOfWk&(1<<uint(int(t.Weekday()))) != 0
	switch {
	case c.domStar && c.dowStar:
		return true
	case c.domStar:
		return dowMatch
	case c.dowStar:
		return domMatch
	default:
		return domMatch || dowMatch
	}
}

// previousAtOrBefore returns the latest firing time at or before t.
func (c Crontab) previousAtOrBefore(t time.Time, loc *time.Location, maxDays int) (time.Time, bool) {
	now := t.In(loc)
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc)
	maxHour, maxMinute := now.Hour(), now.Minute()
	for back := 0; back <= maxDays; back++ {
		if back > 0 {
			day = day.AddDate(0, 0, -1)
			maxHour, maxMinute = 23, 59
		}
		if !c.dayMatches(day) {
			continue
		}
		for hour := maxHour; hour >= 0; hour-- {
			if c.hours&(1<<uint(hour)) == 0 {
				continue
			}
			minute := 59
			if back == 0 && hour == maxHour {
				minute = maxMinute
			}
			for ; minute >= 0; minute-- {
				if c.minutes&(1<<uint(minute)) != 0 {
					return time.Date(day.Year(), day.Month(), day.Day(), hour, minute, 0, 0, loc), true
				}
			}
		}
	}
	return time.Time{}, false
}

// nextAfter returns the earliest firing time strictly after t.
func (c Crontab) nextAfter(t time.Time, loc *time.Location) (time.Time, bool) {
	now := t.In(loc)
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc)
	for ahead := 0; ahead <= maxNextSearchDays; ahead++ {
		if ahead > 0 {
			day = day.AddDate(0, 0, 1)
		}
		if !c.dayMatches(day) {
			continue
		}
		for hour := 0; hour <= 23; hour++ {
			if c.hours&(1<<uint(hour)) == 0 {
				continue
			}
			for minute := 0; minute <= 59; minute++ {
				if c.minutes&(1<<uint(minute)) == 0 {
					continue
				}
				cand := time.Date(day.Year(), day.Month(), day.Day(), hour, minute, 0, 0, loc)
				if cand.After(now) {
					return cand, true
				}
			}
		}
	}
	return time.Time{}, false
}

// CompileWindow resolves the time zone and parses one declared window.
// An unparseable cron expression is an error; an unknown IANA zone degrades to
// UTC so a stale zone database never blocks quota projection.
func CompileWindow(w *v1.QuotaScheduleWindow) (Window, error) {
	if w == nil {
		return Window{}, errors.New("nil quota schedule window")
	}
	cron, err := ParseCron(w.Cron)
	if err != nil {
		return Window{}, err
	}
	if w.Duration.Duration <= 0 {
		return Window{}, fmt.Errorf("window %s: duration must be positive", w.Name)
	}
	return Window{
		Name:     w.Name,
		Location: resolveLocation(w.Timezone),
		Duration: w.Duration.Duration,
		Cron:     cron,
		Source:   w,
	}, nil
}

func resolveLocation(tz string) *time.Location {
	zone := strings.TrimSpace(tz)
	if zone == "" {
		return time.UTC
	}
	loc, err := time.LoadLocation(zone)
	if err != nil || loc == nil {
		return time.UTC
	}
	return loc
}

// Compile compiles every declared window, failing on the first invalid entry.
func Compile(schedules []v1.QuotaScheduleWindow) ([]Window, error) {
	if len(schedules) == 0 {
		return nil, nil
	}
	out := make([]Window, 0, len(schedules))
	for i := range schedules {
		w, err := CompileWindow(&schedules[i])
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, nil
}

// ActiveAt reports whether the window is active at now and, if so, when it ends.
func (w Window) ActiveAt(now time.Time) (time.Time, bool) {
	lookback := int(w.Duration/(24*time.Hour)) + 1
	fired, ok := w.Cron.previousAtOrBefore(now, w.Location, lookback)
	if !ok {
		return time.Time{}, false
	}
	ends := fired.Add(w.Duration)
	if !now.Before(ends) {
		return time.Time{}, false
	}
	return ends, true
}

// NextFiring returns the earliest firing strictly after now.
func (w Window) NextFiring(now time.Time) (time.Time, bool) {
	return w.Cron.nextAfter(now, w.Location)
}

// ActiveWindow returns the first declared window active at now. Windows are
// evaluated in declaration order so overlapping windows resolve deterministically.
func ActiveWindow(schedules []v1.QuotaScheduleWindow, now time.Time) (*v1.QuotaScheduleWindow, bool) {
	for i := range schedules {
		w, err := CompileWindow(&schedules[i])
		if err != nil {
			continue
		}
		if _, ok := w.ActiveAt(now); ok {
			return &schedules[i], true
		}
	}
	return nil, false
}

// NextTransition returns the earliest instant at which the active window set can
// change: either an active window ending or a declared window starting.
func NextTransition(schedules []v1.QuotaScheduleWindow, now time.Time) (time.Time, bool) {
	var (
		best  time.Time
		found bool
	)
	consider := func(t time.Time) {
		if !t.After(now) {
			return
		}
		if !found || t.Before(best) {
			best, found = t, true
		}
	}
	for i := range schedules {
		w, err := CompileWindow(&schedules[i])
		if err != nil {
			continue
		}
		if ends, active := w.ActiveAt(now); active {
			consider(ends)
		}
		if next, ok := w.NextFiring(now); ok {
			consider(next)
		}
	}
	return best, found
}

// NextTransitionForQueues returns the earliest quota window transition across
// every NamespaceQueue, so the cohort projection can requeue precisely.
func NextTransitionForQueues(queues []v1.NamespaceQueue, now time.Time) (time.Time, bool) {
	var (
		best  time.Time
		found bool
	)
	for i := range queues {
		next, ok := NextTransition(queues[i].Spec.Schedules, now)
		if !ok {
			continue
		}
		if !found || next.Before(best) {
			best, found = next, true
		}
	}
	return best, found
}

// ActiveScheduleName returns the name of the window active at now, or "".
func ActiveScheduleName(schedules []v1.QuotaScheduleWindow, now time.Time) string {
	if w, ok := ActiveWindow(schedules, now); ok {
		return w.Name
	}
	return ""
}
