//go:build load

package load

import (
	"cmp"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/workflowservice/v1"
)

// config is the run's settings, read from the environment.
type config struct {
	TemporalAddress string   `json:"temporalAddress"`
	Namespace       string   `json:"namespace"`
	Rates           []int    `json:"rates"`
	Step            duration `json:"step"`
	ReplyDelay      duration `json:"replyDelay"`
	Park            []int    `json:"park"`
	ParkRate        int      `json:"parkRate"`
	DrainLimit      duration `json:"-"`
	Out             string   `json:"-"`
	TemporalPID     int      `json:"-"`
}

func loadConfig(t *testing.T) config {
	t.Helper()
	cfg := config{
		TemporalAddress: os.Getenv("TEMPORAL_ADDRESS"),
		Namespace:       os.Getenv("TEMPORAL_NAMESPACE"),
		Rates:           ints(t, env("KW_LOAD_RATES", "25,50,100,200,400")),
		Step:            duration(envDuration(t, "KW_LOAD_STEP", "30s", true)),
		ReplyDelay:      duration(envDuration(t, "KW_LOAD_REPLY_DELAY", "2s", false)),
		Park:            ints(t, env("KW_LOAD_PARK", "1000,10000")),
		ParkRate:        ints(t, env("KW_LOAD_PARK_RATE", "100"))[0],
		DrainLimit:      duration(envDuration(t, "KW_LOAD_DRAIN_LIMIT", "15m", true)),
		Out:             env("KW_LOAD_OUT", "out"),
	}
	if pid := os.Getenv("KW_LOAD_TEMPORAL_PID"); pid != "" {
		cfg.TemporalPID = ints(t, pid)[0]
	}
	// No defaults: a load run against the wrong Temporal is expensive to undo.
	if cfg.TemporalAddress == "" || cfg.Namespace == "" {
		t.Fatal("set TEMPORAL_ADDRESS and TEMPORAL_NAMESPACE to the Temporal and namespace to load")
	}
	return cfg
}

func env(name, fallback string) string { return cmp.Or(os.Getenv(name), fallback) }

// ints parses a rising list, so the last passing step or level is the highest.
func ints(t *testing.T, s string) []int {
	t.Helper()
	var out []int
	for f := range strings.SplitSeq(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n <= 0 || len(out) > 0 && n <= out[len(out)-1] {
			t.Fatalf("%q is not a rising list of positive integers", s)
		}
		out = append(out, n)
	}
	return out
}

func envDuration(t *testing.T, name, fallback string, positive bool) time.Duration {
	t.Helper()
	s := env(name, fallback)
	d, err := time.ParseDuration(s)
	switch {
	case err != nil:
		t.Fatalf("%s: %v", name, err)
	case d < 0:
		t.Fatalf("%s is %s, and it must not be negative", name, s)
	case positive && d == 0:
		t.Fatalf("%s is %s, and it must be longer than 0", name, s)
	}
	return d
}

// duration is a time.Duration written as "30s" in the result.
type duration time.Duration

func (d duration) d() time.Duration { return time.Duration(d) }

func (d duration) MarshalText() ([]byte, error) { return []byte(d.d().String()), nil }

type result struct {
	Environment environment `json:"environment"`
	Config      config      `json:"config"`
	// Headline is the highest rate whose step passed, or 0 if none did.
	Headline int `json:"headline"`
	// RunsKeepUp is the highest passing rate whose runs started within a second at p99.
	RunsKeepUp int    `json:"runsKeepUp"`
	Steps      []step `json:"steps"`
	// IdleWorker is the worker's memory after the ramp, before any approval is open.
	IdleWorker memory   `json:"idleWorker"`
	Parked     []parked `json:"parked"`
	Drain      *drain   `json:"drain,omitempty"`
}

type environment struct {
	Started         time.Time `json:"started"`
	TemporalVersion string    `json:"temporalVersion"`
	Persistence     string    `json:"persistence"`
	Visibility      string    `json:"visibility"`
	HistoryShards   int32     `json:"historyShards"`
	CPU             string    `json:"cpu"`
	Cores           int       `json:"cores"`
	MemoryGB        float64   `json:"memoryGb"`
	OS              string    `json:"os"`
	// LoadAverage is the machine's load when the run started. Other work on the machine
	// competes with the binaries.
	LoadAverage string `json:"loadAverage"`
	GoVersion   string `json:"goVersion"`
	Commit      string `json:"commit"`
}

// step is one constant rate held for the step's duration.
type step struct {
	Rate          int     `json:"rate"`
	SentPerSecond float64 `json:"sentPerSecond"`
	Sent          int     `json:"sent"`
	Accepted      int     `json:"accepted"`
	Errors        int     `json:"errors"`
	ErrorRate     float64 `json:"errorRate"`
	// Codes counts responses by HTTP status; 0 is a request that got no response.
	Codes      map[string]int `json:"codes"`
	FirstError string         `json:"firstError,omitempty"`
	AcceptMs   latency        `json:"acceptMs"`
	// RunStartMs is from sending an event to its run's start time in Temporal.
	RunStartMs      latency `json:"runStartMs"`
	RunStartSamples int     `json:"runStartSamples"`
	RunStartMissing int     `json:"runStartMissing"`
	// ClockSkewMs bounds the skew between this machine's clock and Temporal's, which
	// RunStartMs includes.
	ClockSkewMs float64 `json:"clockSkewMs"`
	// DrainSeconds is how long the runs took to finish after the step's last send.
	DrainSeconds float64 `json:"drainSeconds"`
	// RunsPerSecond is the step's runs over the time from its first send until its last
	// run finished.
	RunsPerSecond float64 `json:"runsPerSecond"`
	// Queues are the engine's task queues as Temporal saw them at the step's last send.
	Queues map[string]queue `json:"queues"`
	// CPU is the cores each process used while the step sent: CPU time over wall time.
	CPU   map[string]float64 `json:"cpuCores"`
	Pass  bool               `json:"pass"`
	Notes []string           `json:"notes,omitempty"`
}

type queue struct {
	Backlog      int64   `json:"backlog"`
	BacklogAgeMs float64 `json:"backlogAgeMs"`
	AddRate      float64 `json:"addRate"`
	DispatchRate float64 `json:"dispatchRate"`
}

type memory struct {
	RSSMB  float64 `json:"rssMb"`
	HeapMB float64 `json:"heapMb"`
}

type latency struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

// parked is the inbox with Open tasks waiting for one user.
type parked struct {
	Open        int     `json:"open"`
	SendErrors  int     `json:"sendErrors"`
	ParkSeconds float64 `json:"parkSeconds"`
	Listed      int     `json:"listed"`
	ListMs      latency `json:"listMs"`
	// ListCPU is the cores each process used while the list was timed.
	ListCPU map[string]float64 `json:"listCpuCores"`
	Worker  memory             `json:"worker"`
	Server  memory             `json:"server"`
	Pass    bool               `json:"pass"`
	Notes   []string           `json:"notes,omitempty"`
}

// drain is approving every parked task through the inbox.
type drain struct {
	Tasks          int      `json:"tasks"`
	Errors         int      `json:"errors"`
	RespondSeconds float64  `json:"respondSeconds"`
	Seconds        float64  `json:"seconds"`
	Notes          []string `json:"notes,omitempty"`
}

func describeEnvironment(t *testing.T, p *platform) environment {
	t.Helper()
	info, err := p.tc.WorkflowService().GetClusterInfo(t.Context(), &workflowservice.GetClusterInfoRequest{})
	if err != nil {
		t.Fatalf("temporal cluster info: %v", err)
	}
	e := environment{
		Started:         time.Now().UTC(),
		TemporalVersion: info.ServerVersion,
		Persistence:     info.PersistenceStore,
		Visibility:      info.VisibilityStore,
		HistoryShards:   info.HistoryShardCount,
		Cores:           runtime.NumCPU(),
		OS:              runtime.GOOS + "/" + runtime.GOARCH,
		LoadAverage:     command("uptime"),
		GoVersion:       runtime.Version(),
		Commit:          command("git", "rev-parse", "--short", "HEAD"),
	}
	if command("git", "status", "--porcelain") != "" {
		e.Commit += "-dirty"
	}
	if runtime.GOOS == "darwin" {
		e.CPU = command("sysctl", "-n", "machdep.cpu.brand_string")
		bytes, _ := strconv.ParseFloat(command("sysctl", "-n", "hw.memsize"), 64)
		e.MemoryGB = round2(bytes / (1 << 30))
	} else {
		cpuinfo, _ := os.ReadFile("/proc/cpuinfo")
		for line := range strings.Lines(string(cpuinfo)) {
			if name, ok := strings.CutPrefix(line, "model name"); ok {
				e.CPU = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(name), ":"))
				break
			}
		}
		meminfo, _ := os.ReadFile("/proc/meminfo")
		var kb float64
		fmt.Sscanf(strings.TrimPrefix(string(meminfo), "MemTotal:"), "%f", &kb)
		e.MemoryGB = round2(kb / (1 << 20))
	}
	return e
}

func command(name string, args ...string) string {
	out, _ := exec.Command(name, args...).Output()
	return strings.TrimSpace(string(out))
}

// write saves the result so far as result.json and result.md, so an aborted run keeps
// the steps it finished.
func (r *result) write(t *testing.T, dir string) {
	t.Helper()
	writeResult(t, dir, "result", r, r.markdown())
}

func (r *result) markdown() string {
	var b strings.Builder
	e, c := r.Environment, r.Config
	fmt.Fprintf(&b, "Temporal %s on %s, visibility on %s, history shards: %d, namespace `%s`.\n\n",
		e.TemporalVersion, e.Persistence, e.Visibility, e.HistoryShards, c.Namespace)
	fmt.Fprintf(&b, "Binaries, envtest and the load generator on %s, %d cores, %.0f GB, %s, %s. Commit %s. Load at start: %s.\n\n",
		e.CPU, e.Cores, e.MemoryGB, e.OS, e.GoVersion, e.Commit, e.LoadAverage)
	fmt.Fprintf(&b, "Steps of %s each. The fake agent replies after %s.\n\n", c.Step.d(), c.ReplyDelay.d())
	fmt.Fprintf(&b, "Highest rate the gateway accepts with p99 under %s and errors under %.1f%%: **%d events/s**. "+
		"Highest of those whose runs also start within %s at p99: **%d events/s**.\n\n",
		maxP99, maxErrorRate*100, r.Headline, maxRunStartP99, r.RunsKeepUp)

	b.WriteString("| Rate/s | Sent/s | Sent | Accepted | Errors | Accept p50 | p99 | max | Run start p50 | p99 | Drain | Runs/s | Workflow task backlog | CPU cores | Pass |\n")
	b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|\n")
	for _, s := range r.Steps {
		wf := s.Queues["workflow"]
		fmt.Fprintf(&b, "| %d | %.1f | %d | %d | %d | %.1f ms | %.1f ms | %.1f ms | %.0f ms | %.0f ms | %.0f s | %.1f | %d, %.0f ms old | %s | %s |\n",
			s.Rate, s.SentPerSecond, s.Sent, s.Accepted, s.Errors, s.AcceptMs.P50, s.AcceptMs.P99, s.AcceptMs.Max,
			s.RunStartMs.P50, s.RunStartMs.P99, s.DrainSeconds, s.RunsPerSecond, wf.Backlog, wf.BacklogAgeMs, cpuList(s.CPU), yes(s.Pass))
	}
	if len(r.Parked) > 0 {
		fmt.Fprintf(&b, "\nWorker before parking: heap %.0f MiB, RSS %.0f MiB. Inbox list timed over %d requests.\n\n",
			r.IdleWorker.HeapMB, r.IdleWorker.RSSMB, listRequests)
		b.WriteString("| Open tasks | Time to park | Listed | List p50 | p95 | max | CPU cores while listing | Worker heap, RSS | Server heap, RSS | Pass |\n")
		b.WriteString("|---:|---:|---:|---:|---:|---:|---|---:|---:|---|\n")
		for _, p := range r.Parked {
			fmt.Fprintf(&b, "| %d | %.0f s | %d | %.0f ms | %.0f ms | %.0f ms | %s | %.0f, %.0f MiB | %.0f, %.0f MiB | %s |\n",
				p.Open, p.ParkSeconds, p.Listed, p.ListMs.P50, p.ListMs.P95, p.ListMs.Max, cpuList(p.ListCPU),
				p.Worker.HeapMB, p.Worker.RSSMB, p.Server.HeapMB, p.Server.RSSMB, yes(p.Pass))
		}
	}
	if d := r.Drain; d != nil {
		fmt.Fprintf(&b, "\nApproving all %d tasks through the inbox, 16 at a time: %.0f s to answer, %.0f s until every run finished, %d errors.\n",
			d.Tasks, d.RespondSeconds, d.Seconds, d.Errors)
	}
	var notes []string
	for _, s := range r.Steps {
		for _, n := range s.Notes {
			notes = append(notes, fmt.Sprintf("%d/s: %s", s.Rate, n))
		}
	}
	for _, p := range r.Parked {
		for _, n := range p.Notes {
			notes = append(notes, fmt.Sprintf("%d open tasks: %s", p.Open, n))
		}
	}
	if r.Drain != nil {
		notes = append(notes, r.Drain.Notes...)
	}
	if len(notes) > 0 {
		b.WriteString("\nNotes:\n\n")
		for _, n := range notes {
			fmt.Fprintf(&b, "- %s\n", n)
		}
	}
	return b.String()
}

func cpuList(cores map[string]float64) string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(cores)) {
		out = append(out, fmt.Sprintf("%s %.2f", name, cores[name]))
	}
	return strings.Join(out, ", ")
}

func yes(ok bool) string {
	if ok {
		return "yes"
	}
	return "no"
}
