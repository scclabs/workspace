package resourcepool

import (
	"fmt"
	"time"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
)

// IsTidalPool reports whether pool is configured with Tidal availability.
func IsTidalPool(pool *v1.ResourcePool) bool {
	return pool != nil && IsTidalPoolSpec(&pool.Spec)
}

// IsTidalPoolSpec reports whether spec declares Tidal availability.
func IsTidalPoolSpec(spec *v1.ResourcePoolSpec) bool {
	return spec != nil && spec.Availability != nil && spec.Availability.Kind == v1.ResourcePoolAvailabilityTidal
}

// PoolAvailabilityState returns the effective operational state of pool.
func PoolAvailabilityState(pool *v1.ResourcePool) v1.ResourcePoolAvailabilityState {
	if pool == nil || !IsTidalPool(pool) {
		return v1.ResourcePoolAvailabilityStateOnline
	}
	if pool.Status.AvailabilityState != "" {
		return pool.Status.AvailabilityState
	}
	switch pool.Spec.Availability.DesiredState {
	case v1.ResourcePoolDesiredDrain:
		return v1.ResourcePoolAvailabilityStateDraining
	case v1.ResourcePoolDesiredOffline:
		return v1.ResourcePoolAvailabilityStateOffline
	default:
		return v1.ResourcePoolAvailabilityStateOnline
	}
}

// IsPoolAcceptingNewWorkloads reports whether new workloads may be admitted onto pool.
func IsPoolAcceptingNewWorkloads(pool *v1.ResourcePool) bool {
	if !IsTidalPool(pool) {
		return true
	}
	return PoolAvailabilityState(pool) == v1.ResourcePoolAvailabilityStateOnline
}

// TidalEvaluation is the pure output of evaluating a pool's availability window
// against the current clock and live node/workload counts.
type TidalEvaluation struct {
	State            v1.ResourcePoolAvailabilityState
	WindowOpen       bool
	Drained          bool
	NextTransitionAt *time.Time
	Reason           string
	Message          string
}

// EvaluateTidalAvailability computes the operational state of a Tidal pool at now.
func EvaluateTidalAvailability(
	spec *v1.ResourcePoolAvailabilitySpec,
	now time.Time,
	totalNodes, activeWorkloads int32,
) TidalEvaluation {
	if spec == nil || spec.Kind != v1.ResourcePoolAvailabilityTidal {
		return TidalEvaluation{
			State:      v1.ResourcePoolAvailabilityStateOnline,
			WindowOpen: true,
			Drained:    activeWorkloads == 0,
			Reason:     "AlwaysOn",
			Message:    "pool is always on",
		}
	}

	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		shanghai = time.UTC
	}
	loc := LoadTimezone(spec.Timezone, shanghai)
	nowLocal := now.In(loc)

	desired, nextTransition := resolveTidalDesiredState(spec, nowLocal)
	return finalizeTidalEvaluation(desired, nextTransition, totalNodes, activeWorkloads)
}

func resolveTidalDesiredState(
	spec *v1.ResourcePoolAvailabilitySpec,
	nowLocal time.Time,
) (v1.ResourcePoolAvailabilityState, *time.Time) {
	switch spec.DesiredState {
	case v1.ResourcePoolDesiredOnline:
		return v1.ResourcePoolAvailabilityStateOnline, nil
	case v1.ResourcePoolDesiredDrain:
		return v1.ResourcePoolAvailabilityStateDraining, nil
	case v1.ResourcePoolDesiredOffline:
		return v1.ResourcePoolAvailabilityStateOffline, nil
	}

	const lookWindow = 7 * 24 * time.Hour
	onlineExpr, hasOnline := ParseCron(spec.OnlineCron)
	drainExpr, hasDrain := ParseCron(spec.DrainStartCron)
	offlineExpr, hasOffline := ParseCron(spec.OfflineCron)
	if !hasOnline && !hasDrain && !hasOffline {
		return v1.ResourcePoolAvailabilityStateOnline, nil
	}

	var prevOnline, prevDrain, prevOffline time.Time
	var okOnline, okDrain, okOffline bool
	if hasOnline {
		prevOnline, okOnline = onlineExpr.Prev(nowLocal, lookWindow)
	}
	if hasDrain {
		prevDrain, okDrain = drainExpr.Prev(nowLocal, lookWindow)
	}
	if hasOffline {
		prevOffline, okOffline = offlineExpr.Prev(nowLocal, lookWindow)
	}

	var desired v1.ResourcePoolAvailabilityState
	var preDrainEnd time.Time
	switch latestCronWinner(prevOnline, okOnline, prevDrain, okDrain, prevOffline, okOffline) {
	case "online":
		desired = v1.ResourcePoolAvailabilityStateOnline
	case "drain":
		if spec.PreDrainSeconds != nil && *spec.PreDrainSeconds > 0 {
			end := prevDrain.Add(time.Duration(*spec.PreDrainSeconds) * time.Second)
			if nowLocal.Before(end) {
				desired = v1.ResourcePoolAvailabilityStatePreDrain
				preDrainEnd = end
			} else {
				desired = v1.ResourcePoolAvailabilityStateDraining
			}
		} else {
			desired = v1.ResourcePoolAvailabilityStateDraining
		}
	case "offline":
		desired = v1.ResourcePoolAvailabilityStateOffline
	default:
		if hasOnline {
			desired = v1.ResourcePoolAvailabilityStateOffline
		} else {
			desired = v1.ResourcePoolAvailabilityStateOnline
		}
	}

	var candidates []time.Time
	if !preDrainEnd.IsZero() && preDrainEnd.After(nowLocal) {
		candidates = append(candidates, preDrainEnd)
	}
	addNext := func(expr CronExpr, has bool) {
		if has {
			if t, ok := expr.Next(nowLocal, lookWindow); ok {
				candidates = append(candidates, t)
			}
		}
	}
	switch desired {
	case v1.ResourcePoolAvailabilityStateOnline:
		addNext(drainExpr, hasDrain)
		addNext(offlineExpr, hasOffline)
	case v1.ResourcePoolAvailabilityStatePreDrain, v1.ResourcePoolAvailabilityStateDraining:
		addNext(offlineExpr, hasOffline)
		addNext(onlineExpr, hasOnline)
	case v1.ResourcePoolAvailabilityStateOffline:
		addNext(onlineExpr, hasOnline)
	}
	return desired, earliestTime(candidates)
}

func finalizeTidalEvaluation(
	desired v1.ResourcePoolAvailabilityState,
	nextTransition *time.Time,
	totalNodes, activeWorkloads int32,
) TidalEvaluation {
	switch desired {
	case v1.ResourcePoolAvailabilityStateOnline:
		if totalNodes == 0 {
			return TidalEvaluation{
				State:            v1.ResourcePoolAvailabilityStateOffline,
				WindowOpen:       false,
				Drained:          activeWorkloads == 0,
				NextTransitionAt: nextTransition,
				Reason:           "WaitingForNodes",
				Message:          "tidal window is open; waiting for nodes to join",
			}
		}
		return TidalEvaluation{
			State:            v1.ResourcePoolAvailabilityStateOnline,
			WindowOpen:       true,
			Drained:          false,
			NextTransitionAt: nextTransition,
			Reason:           "TidalWindowOpen",
			Message:          fmt.Sprintf("tidal window open with %d node(s)", totalNodes),
		}
	case v1.ResourcePoolAvailabilityStatePreDrain:
		if totalNodes == 0 && activeWorkloads == 0 {
			return TidalEvaluation{
				State:            v1.ResourcePoolAvailabilityStateOffline,
				WindowOpen:       false,
				Drained:          true,
				NextTransitionAt: nextTransition,
				Reason:           "TidalOffline",
				Message:          "tidal pool is offline with 0 nodes",
			}
		}
		return TidalEvaluation{
			State:            v1.ResourcePoolAvailabilityStatePreDrain,
			WindowOpen:       false,
			Drained:          false,
			NextTransitionAt: nextTransition,
			Reason:           "PreDrainHold",
			Message: fmt.Sprintf(
				"pre-drain window active; holding new workloads while %d active workload(s) finish",
				activeWorkloads,
			),
		}
	default:
		if activeWorkloads > 0 {
			return TidalEvaluation{
				State:            v1.ResourcePoolAvailabilityStateDraining,
				WindowOpen:       false,
				Drained:          false,
				NextTransitionAt: nextTransition,
				Reason:           "DrainingWorkloads",
				Message:          fmt.Sprintf("draining %d active workload(s)/attachment(s) before handoff", activeWorkloads),
			}
		}
		if totalNodes > 0 {
			return TidalEvaluation{
				State:            v1.ResourcePoolAvailabilityStateDrained,
				WindowOpen:       false,
				Drained:          true,
				NextTransitionAt: nextTransition,
				Reason:           "PoolDrained",
				Message:          fmt.Sprintf("all %d node(s) drained and ready for cross-cluster handoff", totalNodes),
			}
		}
		return TidalEvaluation{
			State:            v1.ResourcePoolAvailabilityStateOffline,
			WindowOpen:       false,
			Drained:          true,
			NextTransitionAt: nextTransition,
			Reason:           "TidalOffline",
			Message:          "tidal pool is offline with 0 nodes",
		}
	}
}

// TidalRequeueInterval returns the next reconcile delay for a Tidal pool.
func TidalRequeueInterval(eval TidalEvaluation, now time.Time, hasWarmingNodes bool) time.Duration {
	if eval.State == v1.ResourcePoolAvailabilityStateDraining {
		return 5 * time.Second
	}
	var best time.Duration
	consider := func(d time.Duration) {
		if d <= 0 {
			return
		}
		if best == 0 || d < best {
			best = d
		}
	}
	if eval.State == v1.ResourcePoolAvailabilityStatePreDrain || (hasWarmingNodes && eval.WindowOpen) {
		consider(10 * time.Second)
	}
	if eval.NextTransitionAt != nil {
		until := min(max(eval.NextTransitionAt.Sub(now), time.Second), 30*time.Second)
		consider(until)
	}
	return best
}

func latestCronWinner(
	prevOnline time.Time, okOnline bool,
	prevDrain time.Time, okDrain bool,
	prevOffline time.Time, okOffline bool,
) string {
	winner := ""
	var latest time.Time
	consider := func(name string, t time.Time, ok bool) {
		if !ok {
			return
		}
		if winner == "" || !t.Before(latest) {
			winner = name
			latest = t
		}
	}
	consider("online", prevOnline, okOnline)
	consider("drain", prevDrain, okDrain)
	consider("offline", prevOffline, okOffline)
	return winner
}

func earliestTime(candidates []time.Time) *time.Time {
	if len(candidates) == 0 {
		return nil
	}
	best := candidates[0]
	for _, c := range candidates[1:] {
		if c.Before(best) {
			best = c
		}
	}
	return &best
}
