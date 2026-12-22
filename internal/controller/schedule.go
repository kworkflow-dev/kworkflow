package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// catchupWindow is how late a tick may still fire after Temporal was down. A tick missed
// by more than this is skipped, not fired late.
const catchupWindow = time.Minute

// missedAfter is how long after its at a one-shot with no action reads Missed. Temporal
// accepts a tick until the catch-up window ends and records it once the start returns, so
// the start gets one more minute (TestAnAtStillStartingWhenItsWindowEndsIsNotMissed).
const missedAfter = catchupWindow + time.Minute

// Schedules is the part of Temporal's schedule client the reconciler uses, keyed by
// schedule ID. A missing schedule is a serviceerror.NotFound from every method.
type Schedules interface {
	Create(ctx context.Context, opts client.ScheduleOptions) error
	Update(ctx context.Context, opts client.ScheduleOptions) error
	Pause(ctx context.Context, id string) error
	Delete(ctx context.Context, id string) error
	// LastAction is the scheduled time of the schedule's latest action, or the zero
	// time before its first.
	LastAction(ctx context.Context, id string) (time.Time, error)
}

// TemporalSchedules implements Schedules on a Temporal client.
type TemporalSchedules struct{ client.ScheduleClient }

func (s TemporalSchedules) Create(ctx context.Context, opts client.ScheduleOptions) error {
	_, err := s.ScheduleClient.Create(ctx, opts)
	return err
}

func (s TemporalSchedules) Update(ctx context.Context, opts client.ScheduleOptions) error {
	return s.GetHandle(ctx, opts.ID).Update(ctx, client.ScheduleUpdateOptions{
		DoUpdate: func(client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			return &client.ScheduleUpdate{Schedule: &client.Schedule{
				Action: opts.Action,
				Spec:   &opts.Spec,
				Policy: &client.SchedulePolicies{Overlap: opts.Overlap, CatchupWindow: opts.CatchupWindow},
				State:  &client.ScheduleState{Paused: opts.Paused},
			}}, nil
		},
	})
}

func (s TemporalSchedules) Pause(ctx context.Context, id string) error {
	return s.GetHandle(ctx, id).Pause(ctx, client.SchedulePauseOptions{Note: "trigger does not compile"})
}

func (s TemporalSchedules) Delete(ctx context.Context, id string) error {
	return s.GetHandle(ctx, id).Delete(ctx)
}

func (s TemporalSchedules) LastAction(ctx context.Context, id string) (time.Time, error) {
	d, err := s.GetHandle(ctx, id).Describe(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if n := len(d.Info.RecentActions); n > 0 {
		return d.Info.RecentActions[n-1].ScheduleTime, nil
	}
	return time.Time{}, nil
}

func notFound(err error) bool {
	_, ok := errors.AsType[*serviceerror.NotFound](err)
	return ok
}

// scheduleID keys a schedule by when it fires, so reordering the sources moves no fire
// to another source (TestFiredFollowsTheSourceAcrossEdits).
func scheduleID(t *v1alpha1.WorkflowTrigger, s ir.Schedule) string {
	return fmt.Sprintf("sched/%s/%s/%s", t.Namespace, t.Name, s.Key())
}

// tick is the event every run of a schedule sees. It carries no fire time; the run reads
// that as run.scheduledTime.
func tick(t *v1alpha1.WorkflowTrigger, s ir.Schedule) map[string]any {
	data := map[string]any{"cron": s.Cron}
	if !s.At.IsZero() {
		data = map[string]any{"at": s.At.Format(time.RFC3339)}
	}
	return map[string]any{"type": "schedule.tick", "source": t.Name, "data": data}
}

// spec is when a schedule fires. A one-shot is a 7-field cron (second, minute, hour, day
// of month, month, day of week, year) that matches its time in UTC alone.
func spec(s ir.Schedule) client.ScheduleSpec {
	if s.At.IsZero() {
		return client.ScheduleSpec{CronExpressions: []string{s.Cron}, TimeZoneName: s.TimeZone}
	}
	return client.ScheduleSpec{CronExpressions: []string{s.At.Format("5 4 15 2 1 * 2006")}}
}

// desiredSchedules builds the Temporal Schedules a compiled trigger wants. Temporal
// appends the scheduled time to the run ID, so two ticks can't start the same run
// (TestScheduledTriggerStartsAPinnedRun in test/e2e).
func desiredSchedules(ctx context.Context, t *v1alpha1.WorkflowTrigger, trig *ir.Trigger, def *ir.Definition) ([]client.ScheduleOptions, error) {
	var out []client.ScheduleOptions
	for _, s := range trig.Schedules {
		run, err := engine.NewRun(expr.NewBudget(ctx), trig, def, tick(t, s))
		if err != nil {
			return nil, err
		}
		overlap := enumspb.SCHEDULE_OVERLAP_POLICY_SKIP
		if s.AllowOverlap {
			overlap = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
		}
		out = append(out, client.ScheduleOptions{
			ID:   scheduleID(t, s),
			Spec: spec(s),
			Action: &client.ScheduleWorkflowAction{
				ID:        engine.RunID(t.Namespace, t.Name, "sched"+s.Key()),
				Workflow:  engine.RunWorkflowName,
				TaskQueue: engine.TaskQueue,
				Args:      []any{run},
			},
			Overlap:       overlap,
			CatchupWindow: catchupWindow,
			Paused:        t.Spec.Suspend,
		})
	}
	return out, nil
}
