package daytona

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptrace"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/discobox-ai/vm/internal/fsutil"
	"github.com/discobox-ai/vm/pkg/machine"
)

// TestDriverProbe takes VMs through boots, pauses, and resumes with the
// driver, and measures how often a toolbox is silent to it (vm#336). Where the
// driver would restart, stop, pause, or delete a sandbox because its start
// failed, the probe refuses that call, so the sandbox stays as it is, and
// tries its toolbox with TestToolboxProbe's own client, which shares nothing
// with the driver.
//
// It takes TestToolboxProbe's variables, and DAYTONA_PROBE_FORKS: how many
// copies of one committed VM to make and boot, in place of the cycles.
func TestDriverProbe(t *testing.T) {
	key, region := os.Getenv(APIKeyEnv), os.Getenv(RegionEnv)
	if key == "" || region == "" {
		t.Skipf("set %s and %s to probe the driver on Daytona", APIKeyEnv, RegionEnv)
	}
	config, err := machine.ConfigFromValues("daytona", machine.ConfigFromEnv("daytona"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := New(machine.Config{Pool: "probe-" + fsutil.RandomHex(4), Base: os.Getenv(machine.BaseEnv), Keys: machine.KeyFromEnv("daytona"), DriverConfig: config})
	if err != nil {
		t.Fatal(err)
	}
	p := &toolboxProbe{
		base: defaultBaseURL, key: key, region: region,
		schedule: []time.Duration{0, time.Second, 5 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute},
		control:  30 * time.Second, tail: time.Minute, poll: 250 * time.Millisecond,
	}
	if p.longPause, err = time.ParseDuration(probeEnv("DAYTONA_PROBE_LONG_PAUSE", "0s")); err != nil {
		t.Fatal(err)
	}
	if name := os.Getenv("DAYTONA_PROBE_OUT"); name != "" {
		f, err := os.OpenFile(name, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // G304: the file the developer named for this run
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		p.out = f
	}
	n := map[string]int{}
	for name, fallback := range map[string]string{"SANDBOXES": "2", "CYCLES": "1", "FORKS": "0"} {
		if n[name], err = strconv.Atoi(probeEnv("DAYTONA_PROBE_"+name, fallback)); err != nil {
			t.Fatal(err)
		}
	}
	newDriverProbe(d, p).run(t, n["SANDBOXES"], n["CYCLES"], n["FORKS"])
}

// TestDriverProbeOnTheFake checks that a start the toolbox answers is counted
// so, and that one it does not is held and tried by the probe's own client.
func TestDriverProbeOnTheFake(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the fake Daytona's guests run on the host, and Daytona's guests are linux")
	}
	for _, tc := range []struct {
		name          string
		deaf          int
		cycles, forks int
		want          map[string]map[string]int
	}{
		{name: "answers", cycles: 1, want: map[string]map[string]int{"boot": {"answered": 2}, "resume": {"answered": 3}}},
		{name: "forks", forks: 2, want: map[string]map[string]int{"boot": {"answered": 1}, "fork boot": {"answered": 2}}},
		{name: "silent", deaf: 1, want: map[string]map[string]int{"boot": {"held": 1}, "held boot": {verdictNever: 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.deaf > 0 {
				ready, attempt := readyLimit, readyAttempt
				readyLimit, readyAttempt = 400*time.Millisecond, 200*time.Millisecond
				t.Cleanup(func() { readyLimit, readyAttempt = ready, attempt })
			}
			f := newFakeAPI(t, t.TempDir())
			f.deafStarts = tc.deaf
			p := &toolboxProbe{
				base: f.srv.URL, key: fakeKey, region: "us-east", out: io.Discard,
				schedule: []time.Duration{0, 20 * time.Millisecond}, control: time.Minute,
				tail: 2 * time.Second, poll: 5 * time.Millisecond,
			}
			b := newDriverProbe(f.driver(t, machine.DefaultPool, ""), p)
			b.run(t, 1, tc.cycles, tc.forks)
			if !maps.EqualFunc(p.counts, tc.want, maps.Equal) {
				t.Errorf("counts %v, want %v", p.counts, tc.want)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			for _, s := range f.sandboxes {
				if s.status != statusDeleted {
					t.Errorf("sandbox %s (%s) was left behind", s.name, s.status)
				}
			}
		})
	}
}

// errHeld refuses a call that would change a sandbox whose start failed.
var errHeld = errors.New("held by the probe")

// probeOp is one start by the driver. Its calls carry it in their context.
type probeOp struct {
	name   string
	worker int
	kind   string

	mu sync.Mutex
	id string
	// silent counts the toolbox calls that nothing came back to, and answered
	// those that got a 2xx. later is an answer after a silence.
	silent, answered int
	later            bool
	held             string
}

type probeOpKey struct{}

// driverCall is one HTTP call of the driver's, a line of the output.
type driverCall struct {
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"`
	Op      string    `json:"op,omitempty"`
	Sandbox string    `json:"sandbox,omitempty"`
	Method  string    `json:"method"`
	Path    string    `json:"path"`
	// Conn is the connection's own address, and Reused and IdleMS say whether
	// an earlier call used it and how long it then lay idle.
	Conn   string `json:"conn,omitempty"`
	Reused bool   `json:"reused"`
	IdleMS int64  `json:"idle_ms,omitempty"`
	Sent   bool   `json:"sent"`
	Proto  string `json:"proto,omitempty"`
	Status int    `json:"status,omitempty"`
	// HeadMS is when the answer's head came, or the call failed.
	HeadMS int64  `json:"head_ms"`
	Error  string `json:"error,omitempty"`
	// OpenMS is how long the call had been open, in a list of the open ones.
	OpenMS int64 `json:"open_ms,omitempty"`
	// Open is what the driver had open to the sandbox when this call failed,
	// and LastAnswered the last of its calls there that was answered.
	Open         []driverCall `json:"open,omitempty"`
	LastAnswered *driverCall  `json:"last_answered,omitempty"`
}

// driverProbe is the driver, its transport watched.
type driverProbe struct {
	*toolboxProbe
	d    *Driver
	next http.RoundTripper

	// forking is held while a fork is made: Daytona refuses a second fork of a
	// sandbox while one is in progress (409, Dec 22, 2026).
	forking sync.Mutex

	callMu sync.Mutex
	open   map[*driverCall]bool
	last   map[string]driverCall
}

func newDriverProbe(d *Driver, p *toolboxProbe) *driverProbe {
	b := &driverProbe{toolboxProbe: p, d: d, next: d.api.http.Transport, open: map[*driverCall]bool{}, last: map[string]driverCall{}}
	d.api.http.Transport = b
	return b
}

func (b *driverProbe) line(v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.out != nil {
		_, _ = b.out.Write(append(raw, '\n'))
	}
}

// changes reports a call to Daytona's API that restarts, stops, pauses, or
// deletes a sandbox.
func changes(req *http.Request) bool {
	_, action, _ := strings.Cut(strings.TrimPrefix(req.URL.Path[strings.Index(req.URL.Path, "/sandboxes")+1:], "sandboxes/"), "/")
	return req.Method == http.MethodDelete && action == "" ||
		req.Method == http.MethodPost && (action == "restart" || action == "stop" || action == "pause")
}

func (b *driverProbe) RoundTrip(req *http.Request) (*http.Response, error) {
	op, _ := req.Context().Value(probeOpKey{}).(*probeOp)
	c := &driverCall{At: time.Now().UTC(), Kind: "api", Method: req.Method, Path: req.URL.Path}
	api := strings.Contains(req.URL.Path, "/sandboxes") || strings.Contains(req.URL.Path, "/images")
	if head, _, ok := strings.Cut(req.URL.Path, "/processes"); ok && !api {
		c.Kind, c.Sandbox = "toolbox", head[strings.LastIndex(head, "/")+1:]
	} else if _, rest, ok := strings.Cut(req.URL.Path, "/sandboxes/"); ok {
		c.Sandbox, _, _ = strings.Cut(rest, "/")
	}
	if op != nil {
		c.Op = op.kind
		op.mu.Lock()
		if c.Kind == "toolbox" {
			op.id = c.Sandbox
		}
		if c.Kind == "api" && changes(req) {
			op.held = req.Method + " " + req.URL.Path
			op.mu.Unlock()
			c.Error = errHeld.Error()
			b.line(b.with(c))
			return nil, errHeld
		}
		op.mu.Unlock()
	}

	var mu sync.Mutex // a step may come after the call is given up
	var conn httptrace.GotConnInfo
	var sent bool
	trace := &httptrace.ClientTrace{
		GotConn:      func(i httptrace.GotConnInfo) { mu.Lock(); conn = i; mu.Unlock() },
		WroteRequest: func(i httptrace.WroteRequestInfo) { mu.Lock(); sent = i.Err == nil; mu.Unlock() },
	}
	b.callMu.Lock()
	b.open[c] = true
	b.callMu.Unlock()
	resp, err := b.next.RoundTrip(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))

	b.callMu.Lock()
	mu.Lock()
	c.Sent = sent
	if conn.Conn != nil {
		c.Conn, c.Reused, c.IdleMS = conn.Conn.LocalAddr().String(), conn.Reused, conn.IdleTime.Milliseconds()
	}
	mu.Unlock()
	c.HeadMS = time.Since(c.At).Milliseconds()
	if err != nil {
		c.Error = err.Error()
	} else {
		c.Status, c.Proto = resp.StatusCode, resp.Proto
	}
	good := err == nil && resp.StatusCode < 300
	if err != nil {
		delete(b.open, c)
	}
	if good && c.Kind == "toolbox" {
		b.last[c.Sandbox] = *c
	}
	done := *c
	b.callMu.Unlock()

	if op != nil && c.Kind == "toolbox" {
		op.mu.Lock()
		switch {
		case good:
			op.answered++
			op.later = op.later || op.silent > 0
		case err != nil:
			op.silent++
		}
		op.mu.Unlock()
	}
	if err != nil {
		b.line(b.with(&done))
		return nil, err
	}
	b.line(done)
	resp.Body = &probeBody{ReadCloser: resp.Body, closed: func() {
		b.callMu.Lock()
		delete(b.open, c)
		b.callMu.Unlock()
	}}
	return resp, nil
}

// with adds what the driver has open to the call's sandbox, and the last of
// its calls there that was answered.
func (b *driverProbe) with(c *driverCall) driverCall {
	b.callMu.Lock()
	defer b.callMu.Unlock()
	out := *c
	for o := range b.open {
		if o.Sandbox == c.Sandbox && o.Kind == "toolbox" {
			was := *o
			was.OpenMS = time.Since(o.At).Milliseconds()
			out.Open = append(out.Open, was)
		}
	}
	if last, ok := b.last[c.Sandbox]; ok {
		out.LastAnswered = &last
	}
	return out
}

// probeBody says when an answer's body is closed.
type probeBody struct {
	io.ReadCloser
	once   sync.Once
	closed func()
}

func (r *probeBody) Close() error {
	r.once.Do(r.closed)
	return r.ReadCloser.Close()
}

func (b *driverProbe) count(transition, what string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.counts == nil {
		b.counts = map[string]map[string]int{}
	}
	if b.counts[transition] == nil {
		b.counts[transition] = map[string]int{}
	}
	b.counts[transition][what]++
}

// begin runs one start by the driver and counts it. A sandbox the driver would
// have changed, because its start failed, is held, tried, and removed: ok is
// then false.
func (b *driverProbe) begin(ctx context.Context, t *testing.T, worker int, name, kind string, start func(context.Context) error) (ok bool, err error) {
	t.Helper()
	op := &probeOp{name: name, worker: worker, kind: kind}
	began := time.Now()
	err = start(context.WithValue(ctx, probeOpKey{}, op))
	op.mu.Lock()
	defer op.mu.Unlock()
	hide := func(s string) string {
		if op.id == "" {
			return s
		}
		return strings.ReplaceAll(s, op.id, "<"+name+">")
	}
	what := "answered"
	switch {
	case op.held != "":
		what = "held"
	case err != nil:
		what = "failed"
	case op.later:
		what = "answered a later try"
	}
	b.count(kind, what)
	b.line(map[string]any{"at": time.Now().UTC(), "kind": "start", "op": kind, "worker": worker, "sandbox": op.id, "what": what, "ms": time.Since(began).Milliseconds(), "silent": op.silent, "answered": op.answered, "held": op.held, "error": fmt.Sprint(err)})
	if op.held == "" {
		if err != nil {
			return false, errors.New(hide(err.Error()))
		}
		return true, nil
	}
	t.Logf("%s, %s: held after %s, %d toolbox calls silent and %d answered: %s", name, kind, time.Since(began).Round(time.Second), op.silent, op.answered, hide(err.Error()))
	if op.id == "" {
		return false, errors.New("held before a toolbox call, so its sandbox is not known: " + err.Error())
	}
	sb := &probeSandbox{id: op.id, name: name, worker: worker}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 90*time.Second)
		defer cancel()
		if rerr := b.remove(cctx, sb); rerr != nil {
			t.Errorf("sandbox %s may be left behind, delete it: %v", name, sb.hidden(rerr))
		}
	}()
	v, err := b.observe(ctx, t, sb, "held "+kind, began)
	if err != nil {
		return false, sb.hidden(err)
	}
	if v == verdictNever && kind == "resume" && b.longPause > 0 {
		if _, err := b.resume(ctx, t, sb, "long-pause resume", b.longPause); err != nil {
			return false, sb.hidden(err)
		}
	}
	return false, nil
}

// bootID is the guest kernel's, which a resume keeps and a boot does not.
func (b *driverProbe) bootID(ctx context.Context, m machine.Machine) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	var out, stderr bytes.Buffer
	code, err := machine.Run(ctx, m, machine.ExecRequest{Argv: []string{"cat", "/proc/sys/kernel/random/boot_id"}}, nil, &out, &stderr)
	if err == nil && code != 0 {
		err = fmt.Errorf("exit %d: %s", code, stderr.String())
	}
	return strings.TrimSpace(out.String()), err
}

func (b *driverProbe) spec(name string) machine.InstanceSpec {
	return machine.InstanceSpec{Name: name, CPUs: 2, Memory: 2 << 30}
}

// fresh makes a VM and boots it, and begins again with another where the first
// was held.
func (b *driverProbe) fresh(ctx context.Context, t *testing.T, worker int) (inst machine.Instance, ok bool, err error) {
	t.Helper()
	spec := b.spec(fmt.Sprintf("probe-%d-%s", worker, fsutil.RandomHex(3)))
	spec.Start = &machine.BootOptions{}
	ok, err = b.begin(ctx, t, worker, spec.Name, "boot", func(ctx context.Context) (err error) {
		inst, err = b.d.Create(ctx, spec)
		return err
	})
	return inst, ok, err
}

// cycles boots a VM, then stops and starts it once and pauses and resumes it
// three times, for each cycle. In every other cycle a process's output stream
// stays open across the pauses.
func (b *driverProbe) cycles(ctx context.Context, t *testing.T, worker, cycles int) error {
	t.Helper()
	inst, ok, err := b.fresh(ctx, t, worker)
	if err != nil {
		return err
	}
	for n := range cycles {
		if !ok {
			if inst, ok, err = b.fresh(ctx, t, worker); err != nil {
				return err
			}
			if !ok {
				continue
			}
		}
		if err := b.d.stopAndWait(ctx, inst.ID); err != nil {
			return fmt.Errorf("stop: %w", err)
		}
		var m machine.Machine
		start := func(ctx context.Context) (err error) {
			m, err = b.d.Start(ctx, inst, machine.BootOptions{})
			return err
		}
		if ok, err = b.begin(ctx, t, worker, inst.Name, "boot", start); err != nil {
			return err
		}
		if !ok {
			continue
		}
		boot, err := b.bootID(ctx, m)
		if err != nil {
			return fmt.Errorf("exec after a boot: %w", err)
		}
		if n%2 == 1 {
			stream, err := m.Exec(ctx, machine.ExecRequest{Argv: []string{"sleep", "86400"}})
			if err != nil {
				return fmt.Errorf("exec of a process to keep: %w", err)
			}
			go func() { _, _ = stream.Wait(io.Discard, io.Discard) }()
		}
		for range 3 {
			if err := b.d.pauseAndWait(ctx, inst.ID); err != nil {
				return fmt.Errorf("pause: %w", err)
			}
			if ok, err = b.begin(ctx, t, worker, inst.Name, "resume", start); err != nil {
				return err
			}
			if !ok {
				break
			}
			now, err := b.bootID(ctx, m)
			if err != nil {
				return fmt.Errorf("exec after a resume: %w", err)
			}
			b.line(map[string]any{"at": time.Now().UTC(), "kind": "memory", "worker": worker, "sandbox": inst.ID, "kept": now == boot, "stream": n%2 == 1})
			if now != boot {
				t.Errorf("%s: a resume booted the guest again", inst.Name)
			}
		}
	}
	return nil
}

// forks commits one VM that ran systemd, and boots copies of it, as many at
// once as there are workers.
func (b *driverProbe) forks(ctx context.Context, t *testing.T, workers, forks int) error {
	t.Helper()
	seed, ok, err := b.fresh(ctx, t, 0)
	if err != nil || !ok {
		return errors.Join(errors.New("the VM to commit did not boot"), err)
	}
	if err := b.d.stopAndWait(ctx, seed.ID); err != nil {
		return fmt.Errorf("stop: %w", err)
	}
	if seed, err = b.d.Commit(ctx, seed); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	next := make(chan int)
	go func() {
		defer close(next)
		for i := range forks {
			next <- i
		}
	}()
	var wg sync.WaitGroup
	for worker := range workers {
		wg.Go(func() {
			for i := range next {
				if err := b.fork(ctx, t, worker, i, seed); err != nil {
					t.Errorf("fork %d: %v", i, err)
				}
			}
		})
	}
	wg.Wait()
	return nil
}

func (b *driverProbe) fork(ctx context.Context, t *testing.T, worker, i int, seed machine.Instance) error {
	t.Helper()
	spec := b.spec(fmt.Sprintf("probe-fork-%d", i))
	spec.From = &seed
	b.forking.Lock()
	inst, err := b.d.Create(ctx, spec)
	b.forking.Unlock()
	if err != nil {
		return err
	}
	ok, err := b.begin(ctx, t, worker, inst.Name, "fork boot", func(ctx context.Context) error {
		_, err := b.d.Start(ctx, inst, machine.BootOptions{})
		return err
	})
	if err != nil || !ok {
		return err
	}
	return b.d.Destroy(ctx, inst)
}

func (b *driverProbe) run(t *testing.T, sandboxes, cycles, forks int) {
	t.Helper()
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		// Time is left to remove the VMs in.
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-5*time.Minute))
		defer cancel()
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Minute)
		defer cancel()
		vms, err := b.d.Instances(cctx)
		if err != nil {
			t.Errorf("list what is left in pool %s: %v", b.d.pool, err)
		}
		for _, vm := range vms {
			if err := b.d.Destroy(cctx, vm); err != nil {
				t.Errorf("%s in pool %s is left behind, delete it: %v", vm.Name, b.d.pool, err)
			}
		}
	}()
	if forks > 0 {
		if err := b.forks(ctx, t, sandboxes, forks); err != nil {
			t.Error(err)
		}
	} else {
		var wg sync.WaitGroup
		for i := range sandboxes {
			wg.Go(func() {
				if err := b.cycles(ctx, t, i, cycles); err != nil {
					t.Errorf("sandbox %d: %v", i, err)
				}
			})
		}
		wg.Wait()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, transition := range slices.Sorted(maps.Keys(b.counts)) {
		t.Logf("%s: %v", transition, b.counts[transition])
	}
}
