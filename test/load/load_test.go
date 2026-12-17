//go:build load

// Package load measures how much the platform handles: the gateway's accept rate, the
// time from an event to its run's start, and the inbox with many open human tasks. It runs
// the server and worker binaries against the Temporal that TEMPORAL_ADDRESS names. See
// docs/load.md.
package load

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	vegeta "github.com/tsenart/vegeta/v12/lib"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/ids"
)

// The pass bar for a gateway step.
const (
	maxP99       = 250 * time.Millisecond
	maxErrorRate = 0.001
	// A step's runs keep up when the run of nearly every event starts within this time.
	maxRunStartP99 = time.Second
	// runStartSamples is how many events per step are traced to their run's start.
	runStartSamples = 100
	listRequests    = 20
)

func TestLoad(t *testing.T) {
	cfg := loadConfig(t)
	if err := os.MkdirAll(cfg.Out, 0o755); err != nil {
		t.Fatal(err)
	}
	p := startPlatform(t, cfg)
	res := &result{Environment: describeEnvironment(t, p), Config: cfg}

	for _, rate := range cfg.Rates {
		s := p.step(t, cfg, rate)
		t.Logf("%d/s: %d sent, %d accepted, p50 %.1f ms, p99 %.1f ms, run start p50 %.0f ms, pass %v",
			rate, s.Sent, s.Accepted, s.AcceptMs.P50, s.AcceptMs.P99, s.RunStartMs.P50, s.Pass)
		res.Steps = append(res.Steps, s)
		if s.Pass {
			res.Headline = rate
		}
		if s.Pass && s.RunStartMs.P99 < ms(maxRunStartP99) {
			res.RunsKeepUp = rate
		}
		res.write(t, cfg.Out)
		if !s.Pass {
			break
		}
	}

	res.IdleWorker = p.memory(t, cfg, "worker")
	var taskIDs []string
	for _, n := range cfg.Park {
		pk, ids := p.park(t, cfg, n)
		t.Logf("%d open tasks: listed %d, list p50 %.0f ms, max %.0f ms, worker heap %.0f MiB",
			pk.Open, pk.Listed, pk.ListMs.P50, pk.ListMs.Max, pk.Worker.HeapMB)
		res.Parked = append(res.Parked, pk)
		taskIDs = ids
		res.write(t, cfg.Out)
		if !pk.Pass {
			break
		}
	}
	if len(taskIDs) > 0 {
		res.Drain = p.drain(t, taskIDs)
		res.write(t, cfg.Out)
	}
}

// step sends events to the agent source at rate for cfg.Step, waits until every run it
// started has finished, then traces a sample of events to their run's start.
func (p *platform) step(t *testing.T, cfg config, rate int) step {
	t.Helper()
	before := p.sample(t, cfg.TemporalPID)
	start := time.Now()
	results := p.attack(agentSource, rate, cfg.Step.d())
	wall := time.Since(start)
	after := p.sample(t, cfg.TemporalPID)

	s := summarize(rate, results)
	s.Queues = p.queues(t)
	s.CPU = cores(before, after, wall)
	drained, err := p.waitCount(t.Context(), p.running(""), 0, p.drainLimit)
	s.DrainSeconds = round2(drained.Seconds())
	s.RunsPerSecond = round2(float64(s.Accepted) / (wall + drained).Seconds())
	if err != nil {
		s.Notes = append(s.Notes, "runs did not drain: "+err.Error())
	}
	p.traceRunStarts(t, &s, results)
	s.Pass = s.AcceptMs.P99 < ms(maxP99) && s.ErrorRate < maxErrorRate && len(s.Notes) == 0
	return s
}

// attack sends events to source at a constant rate. vegeta keeps the rate whatever the
// latency, so a slow gateway shows as latency and not as a lower rate.
func (p *platform) attack(source string, rate int, d time.Duration) []vegeta.Result {
	url := p.baseURL + "/v1/events/" + p.ns + "/" + source
	header := http.Header{"Authorization": {"Bearer " + directToken}, "Content-Type": {"application/json"}}
	targeter := func(tgt *vegeta.Target) error {
		n := p.seq.Add(1)
		*tgt = vegeta.Target{Method: http.MethodPost, URL: url, Header: header,
			Body: fmt.Appendf(nil, `{"specversion":"1.0","id":"%d","source":"load","type":"load.event","data":{"n":%d}}`, n, n)}
		return nil
	}
	attacker := vegeta.NewAttacker(vegeta.Timeout(15*time.Second), vegeta.KeepAlive(true))
	var out []vegeta.Result
	for r := range attacker.Attack(targeter, vegeta.Rate{Freq: rate, Per: time.Second}, d, source) {
		out = append(out, *r)
	}
	return out
}

// queues reads Temporal's stats for the engine's workflow and activity task queues. A
// backlog that grows while the add rate passes the dispatch rate means the worker is not
// taking tasks as fast as Temporal makes them.
func (p *platform) queues(t *testing.T) map[string]queue {
	t.Helper()
	out := map[string]queue{}
	for name, typ := range map[string]enumspb.TaskQueueType{"workflow": enumspb.TASK_QUEUE_TYPE_WORKFLOW, "activity": enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
		resp, err := p.tc.WorkflowService().DescribeTaskQueue(t.Context(), &workflowservice.DescribeTaskQueueRequest{
			Namespace: p.namespace, TaskQueue: &taskqueuepb.TaskQueue{Name: engine.TaskQueue}, TaskQueueType: typ, ReportStats: true,
		})
		if err != nil {
			t.Logf("describe %s task queue: %v", name, err)
			continue
		}
		st := resp.GetStats()
		out[name] = queue{
			Backlog:      st.GetApproximateBacklogCount(),
			BacklogAgeMs: ms(st.GetApproximateBacklogAge().AsDuration()),
			AddRate:      round2(float64(st.GetTasksAddRate())),
			DispatchRate: round2(float64(st.GetTasksDispatchRate())),
		}
	}
	return out
}

func summarize(rate int, results []vegeta.Result) step {
	s := step{Rate: rate, Sent: len(results), Codes: map[string]int{}}
	latencies := make([]time.Duration, 0, len(results))
	for _, r := range results {
		latencies = append(latencies, r.Latency)
		s.Codes[strconv.Itoa(int(r.Code))]++
		// The gateway answers 202 only for an accepted event that started its dispatch. A
		// duplicate or a non-match is a 200 and counts as an error here.
		if r.Code == http.StatusAccepted {
			s.Accepted++
		} else if s.FirstError == "" {
			s.FirstError = strings.TrimSpace(r.Error + " " + string(r.Body))
		}
	}
	s.Errors = s.Sent - s.Accepted
	if s.Sent > 0 {
		s.ErrorRate = float64(s.Errors) / float64(s.Sent)
	}
	if len(results) > 1 {
		span := results[len(results)-1].Timestamp.Sub(results[0].Timestamp)
		s.SentPerSecond = round2(float64(len(results)-1) / span.Seconds())
	}
	s.AcceptMs = percentiles(latencies)
	return s
}

// traceRunStarts takes up to runStartSamples accepted events, evenly spread over the step,
// and measures from each send to its run's start time in Temporal. The dispatch workflow
// starts before the gateway answers, so its start time must fall inside the request; how
// far it falls outside bounds the clock skew between this machine and Temporal's.
func (p *platform) traceRunStarts(t *testing.T, s *step, results []vegeta.Result) {
	t.Helper()
	var accepted []vegeta.Result
	for _, r := range results {
		if r.Code == http.StatusAccepted {
			accepted = append(accepted, r)
		}
	}
	n := min(len(accepted), runStartSamples)
	var starts []time.Duration
	for i := range n {
		r := accepted[i*len(accepted)/n]
		var reply struct {
			EventID string   `json:"eventId"`
			Targets []string `json:"targets"`
		}
		if err := json.Unmarshal(r.Body, &reply); err != nil || len(reply.Targets) != 1 {
			s.RunStartMissing++
			continue
		}
		run, err := p.startTime(t, reply.Targets[0])
		if err != nil {
			s.RunStartMissing++
			continue
		}
		starts = append(starts, run.Sub(r.Timestamp))
		dispatch, err := p.startTime(t, fmt.Sprintf("evt/%s/%s/%s", p.ns, agentSource, ids.Short(reply.EventID)))
		if err == nil {
			skew := max(r.Timestamp.Sub(dispatch), dispatch.Sub(r.End()), 0)
			s.ClockSkewMs = max(s.ClockSkewMs, ms(skew))
		}
	}
	s.RunStartSamples = len(starts)
	s.RunStartMs = percentiles(starts)
	if s.RunStartMissing > 0 {
		s.Notes = append(s.Notes, fmt.Sprintf("%d sampled events have no run", s.RunStartMissing))
	}
}

func (p *platform) startTime(t *testing.T, workflowID string) (time.Time, error) {
	d, err := p.tc.DescribeWorkflow(t.Context(), workflowID, "")
	if err != nil {
		return time.Time{}, err
	}
	return d.WorkflowStartTime, nil
}

// park sends events to the approval source until open tasks number total, waits until
// Temporal's visibility store shows all of them, and then times the inbox list for the
// one user they are all assigned to. It returns the listed task IDs.
func (p *platform) park(t *testing.T, cfg config, total int) (parked, []string) {
	t.Helper()
	var open int64
	if n, err := p.count(t.Context(), p.openTasks()); err == nil {
		open = n
	}
	start := time.Now()
	var sent step
	// vegeta stops on time, not count, so the last hit may go unsent or one extra may go.
	// A duration of 0 would make it send until stopped.
	if add := total - int(open); add > 0 {
		sent = summarize(cfg.ParkRate, p.attack(approvalSource, cfg.ParkRate, time.Duration(add)*time.Second/time.Duration(cfg.ParkRate)))
	}
	pk := parked{Open: int(open) + sent.Accepted, SendErrors: sent.Errors}
	if _, err := p.waitCount(t.Context(), p.openTasks(), int64(pk.Open), p.drainLimit); err != nil {
		pk.Notes = append(pk.Notes, err.Error())
	}
	pk.ParkSeconds = round2(time.Since(start).Seconds())

	var latencies []time.Duration
	var listed []string
	before, start := p.sample(t, cfg.TemporalPID), time.Now()
	for range listRequests {
		took, taskIDs, err := p.listTasks(t)
		if err != nil {
			pk.Notes = append(pk.Notes, err.Error())
			break
		}
		latencies, listed = append(latencies, took), taskIDs
	}
	pk.ListCPU = cores(before, p.sample(t, cfg.TemporalPID), time.Since(start))
	pk.Listed = len(listed)
	pk.ListMs = percentiles(latencies)
	pk.Worker, pk.Server = p.memory(t, cfg, "worker"), p.memory(t, cfg, "server")
	pk.Pass = pk.SendErrors == 0 && pk.Listed == pk.Open && len(pk.Notes) == 0
	return pk, listed
}

func (p *platform) openTasks() string {
	return p.running(fmt.Sprintf("WorkflowType = '%s'", engine.HumanTaskWorkflowName))
}

func (p *platform) listTasks(t *testing.T) (time.Duration, []string, error) {
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, p.baseURL+"/v1/tasks", nil)
	req.Header.Set("Authorization", "Bearer "+inboxToken)
	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	var body struct {
		Tasks []struct{ ID string } `json:"tasks"`
	}
	err = json.NewDecoder(resp.Body).Decode(&body)
	took := time.Since(start)
	if err != nil || resp.StatusCode != http.StatusOK {
		return 0, nil, fmt.Errorf("list tasks: %d %v", resp.StatusCode, err)
	}
	taskIDs := make([]string, len(body.Tasks))
	for i, task := range body.Tasks {
		taskIDs[i] = task.ID
	}
	return took, taskIDs, nil
}

// drain approves every task through the inbox, 16 at a time, and waits until every run
// has finished.
func (p *platform) drain(t *testing.T, taskIDs []string) *drain {
	t.Helper()
	d := &drain{Tasks: len(taskIDs)}
	var errs atomic.Int64
	work := make(chan string)
	var wg sync.WaitGroup
	start := time.Now()
	for range 16 {
		wg.Go(func() {
			for id := range work {
				body, _ := json.Marshal(map[string]any{"id": id, "approved": true})
				req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, p.baseURL+"/v1/tasks/respond", bytes.NewReader(body))
				req.Header.Set("Authorization", "Bearer "+inboxToken)
				resp, err := http.DefaultClient.Do(req)
				if err != nil || resp.StatusCode != http.StatusOK {
					errs.Add(1)
				}
				if err == nil {
					resp.Body.Close()
				}
			}
		})
	}
	for _, id := range taskIDs {
		work <- id
	}
	close(work)
	wg.Wait()
	d.RespondSeconds = round2(time.Since(start).Seconds())
	d.Errors = int(errs.Load())
	if _, err := p.waitCount(context.WithoutCancel(t.Context()), p.running(""), 0, p.drainLimit); err != nil {
		d.Notes = append(d.Notes, err.Error())
	}
	d.Seconds = round2(time.Since(start).Seconds())
	return d
}

// cores is the cores each process used between two samples: CPU time over wall time.
func cores(before, after map[string]usage, wall time.Duration) map[string]float64 {
	out := map[string]float64{}
	for name, a := range after {
		if b, ok := before[name]; ok {
			out[name] = round2((a.cpu - b.cpu).Seconds() / wall.Seconds())
		}
	}
	return out
}

// percentiles uses the nearest rank: the pth percentile is the smallest value with at
// least p% of the values at or below it.
func percentiles(ds []time.Duration) latency {
	if len(ds) == 0 {
		return latency{}
	}
	slices.Sort(ds)
	at := func(p int) float64 { return ms(ds[(p*len(ds)+99)/100-1]) }
	return latency{P50: at(50), P95: at(95), P99: at(99), Max: ms(ds[len(ds)-1])}
}

func ms(d time.Duration) float64 { return round2(float64(d) / float64(time.Millisecond)) }

func mb(bytes int64) float64 { return round2(float64(bytes) / (1 << 20)) }

func round2(f float64) float64 { return float64(int64(f*100+0.5)) / 100 }
