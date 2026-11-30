package resourcepool

import (
	"strconv"
	"strings"
	"time"
)

// CronExpr represents a parsed 5-field standard cron expression (min hour dom month dow).
type CronExpr struct {
	min   map[int]bool
	hour  map[int]bool
	dom   map[int]bool
	month map[int]bool
	dow   map[int]bool
}

// ParseCron parses a 5-field standard cron expression supporting wildcards,
// lists, ranges, steps, and Sunday as either 0 or 7.
func ParseCron(expr string) (CronExpr, bool) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return CronExpr{}, false
	}
	minSet, ok := parseCronField(fields[0], 0, 59, false)
	if !ok {
		return CronExpr{}, false
	}
	hourSet, ok := parseCronField(fields[1], 0, 23, false)
	if !ok {
		return CronExpr{}, false
	}
	domSet, ok := parseCronField(fields[2], 1, 31, false)
	if !ok {
		return CronExpr{}, false
	}
	monthSet, ok := parseCronField(fields[3], 1, 12, false)
	if !ok {
		return CronExpr{}, false
	}
	dowSet, ok := parseCronField(fields[4], 0, 6, true)
	if !ok {
		return CronExpr{}, false
	}
	return CronExpr{min: minSet, hour: hourSet, dom: domSet, month: monthSet, dow: dowSet}, true
}

// Matches reports whether t satisfies c.
func (c CronExpr) Matches(t time.Time) bool {
	return c.min[t.Minute()] &&
		c.hour[t.Hour()] &&
		c.dom[t.Day()] &&
		c.month[int(t.Month())] &&
		c.dow[int(t.Weekday())]
}

// Prev returns the most recent minute at or before from (within maxLookback) matching c.
func (c CronExpr) Prev(from time.Time, maxLookback time.Duration) (time.Time, bool) {
	cur := from.Truncate(time.Minute)
	steps := max(int(maxLookback/time.Minute), 0)
	for offset := 0; offset <= steps; offset++ {
		t := cur.Add(-time.Duration(offset) * time.Minute)
		if c.Matches(t) {
			return t, true
		}
	}
	return time.Time{}, false
}

// Next returns the earliest minute strictly after after (within maxLookahead) matching c.
func (c CronExpr) Next(after time.Time, maxLookahead time.Duration) (time.Time, bool) {
	cur := after.Truncate(time.Minute).Add(time.Minute)
	steps := int(maxLookahead / time.Minute)
	if steps < 1 {
		return time.Time{}, false
	}
	for offset := range steps {
		t := cur.Add(time.Duration(offset) * time.Minute)
		if c.Matches(t) {
			return t, true
		}
	}
	return time.Time{}, false
}

// LoadTimezone resolves an IANA timezone name, returning fallback (or time.UTC) if empty or invalid.
func LoadTimezone(tz string, fallback *time.Location) *time.Location {
	if fallback == nil {
		fallback = time.UTC
	}
	tz = strings.TrimSpace(tz)
	if tz == "" {
		return fallback
	}
	if loaded, err := time.LoadLocation(tz); err == nil {
		return loaded
	}
	return fallback
}

func parseCronField(field string, minVal, maxVal int, isDOW bool) (map[int]bool, bool) {
	out := make(map[int]bool)
	for part := range strings.SplitSeq(field, ",") {
		base, stepStr, hasStep := strings.Cut(part, "/")
		step := 1
		if hasStep {
			n, err := strconv.Atoi(stepStr)
			if err != nil || n <= 0 {
				return nil, false
			}
			step = n
		}
		start, end := minVal, maxVal
		if base != "*" {
			if aStr, bStr, isRange := strings.Cut(base, "-"); isRange {
				a, errA := strconv.Atoi(aStr)
				b, errB := strconv.Atoi(bStr)
				if errA != nil || errB != nil || a > b {
					return nil, false
				}
				start, end = a, b
			} else {
				v, err := strconv.Atoi(base)
				if err != nil {
					return nil, false
				}
				start, end = v, v
			}
		}
		upperBound := maxVal
		if isDOW {
			upperBound = 7
		}
		for v := start; v <= end; v += step {
			val := v
			if val < minVal || val > upperBound {
				return nil, false
			}
			if isDOW && val == 7 {
				val = 0
			}
			out[val] = true
		}
	}
	return out, len(out) > 0
}
