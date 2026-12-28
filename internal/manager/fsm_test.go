package manager

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/config"
	"github.com/bismigel/vramsched/internal/driver"
)

type countingDriver struct {
	*driver.MockDriver
	acquires atomic.Int64
	releases atomic.Int64
}

func (c *countingDriver) Acquire(ctx context.Context) (string, error) {
	c.acquires.Add(1)
	return c.MockDriver.Acquire(ctx)
}

func (c *countingDriver) Release(ctx context.Context, target driver.State) error {
	c.releases.Add(1)
	return c.MockDriver.Release(ctx, target)
}

func newTestManager(t *testing.T, models ...ModelOptions) *Manager {
	t.Helper()
	mgr, err := NewManager(ManagerOptions{Models: models})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = mgr.Close(ctx)
	})
	return mgr
}

func newMock(t *testing.T, id string, opts driver.MockOptions) *driver.MockDriver {
	t.Helper()
	d, err := driver.NewMockDriver(id, opts)
	if err != nil {
		t.Fatalf("NewMockDriver: %v", err)
	}
	return d
}

func TestWaiterQueueOrdering(t *testing.T) {
	now := time.Now()
	ctx := context.Background()
	batchCold := &waiter{ctx: ctx, priority: PriorityBatch, seq: 1, arrival: now}
	apiWarm := &waiter{ctx: ctx, priority: PriorityAPI, seq: 2, arrival: now.Add(time.Millisecond), warm: true}
	apiColdOld := &waiter{ctx: ctx, priority: PriorityAPI, seq: 3, arrival: now.Add(2 * time.Millisecond)}
	interactiveCold := &waiter{ctx: ctx, priority: PriorityInteractive, seq: 4, arrival: now.Add(3 * time.Millisecond)}
	interactiveWarm := &waiter{ctx: ctx, priority: PriorityInteractive, seq: 5, arrival: now.Add(4 * time.Millisecond), warm: true}

	var q waiterQueue
	for _, w := range []*waiter{batchCold, apiColdOld, apiWarm, interactiveCold, interactiveWarm} {
		q.add(w)
	}
	q.sort()
	want := []*waiter{interactiveWarm, interactiveCold, apiWarm, apiColdOld, batchCold}
	for i, w := range want {
		if q.items[i] != w {
			t.Fatalf("position %d = seq %d, want seq %d", i, q.items[i].seq, w.seq)
		}
	}
}

func TestParsePriority(t *testing.T) {
	if ParsePriority("interactive") != PriorityInteractive {
		t.Error("interactive")
	}
	if ParsePriority("BATCH") != PriorityBatch {
		t.Error("batch")
	}
	if ParsePriority("") != PriorityAPI {
		t.Error("empty should default api")
	}
	if ParsePriority("nonsense") != PriorityAPI {
		t.Error("unknown should default api")
	}
}

func TestConcurrentAcquireCoalescingWithEviction(t *testing.T) {
	const modelID = "target"
	opts := driver.MockOptions{
		WakeDelay:         60 * time.Millisecond,
		SleepDelay:        10 * time.Millisecond,
		VRAMRequiredMB:    4096,
		HostRAMRequiredMB: 4096,
	}
	mock := newMock(t, modelID, opts)
	cd := &countingDriver{MockDriver: mock}

	victim := newMock(t, "victim", driver.MockOptions{
		WakeDelay:         5 * time.Millisecond,
		SleepDelay:        40 * time.Millisecond,
		VRAMRequiredMB:    8192,
		HostRAMRequiredMB: 8192,
	})

	mgr := newTestManager(t,
		ModelOptions{Driver: cd, IdleTTL: time.Minute, StartupTimeout: 5 * time.Second},
		ModelOptions{Driver: victim, IdleTTL: time.Minute, StartupTimeout: 5 * time.Second},
	)
	ctx := context.Background()

	// Victim is active before the eviction race begins.
	if _, err := mgr.Acquire(ctx, "victim", PriorityAPI); err != nil {
		t.Fatalf("acquire victim: %v", err)
	}
	_ = mgr.Release("victim")

	// Put target into SleepingL1 with one initial acquire/release cycle.
	if _, err := mgr.Acquire(ctx, modelID, PriorityAPI); err != nil {
		t.Fatalf("initial acquire: %v", err)
	}
	_ = mgr.Release(modelID)
	if err := mgr.Evict(ctx, modelID, driver.StateSleepingL1); err != nil {
		t.Fatalf("sleep target: %v", err)
	}
	beforeAcquires := cd.acquires.Load()
	beforeReleases := cd.releases.Load()

	// Start an eviction of victim in the background while 20 mixed-priority
	// requests pile onto the sleeping target.
	evictDone := make(chan error, 1)
	go func() {
		evictDone <- mgr.Evict(ctx, "victim", driver.StateSleepingL1)
	}()

	const n = 20
	priorities := []Priority{PriorityInteractive, PriorityAPI, PriorityBatch}
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			endpoint, err := mgr.Acquire(ctx, modelID, priorities[i%len(priorities)])
			if err != nil {
				errCh <- err
				return
			}
			if endpoint == "" {
				errCh <- errors.New("empty endpoint")
				return
			}
		}(i)
	}

	// Give all goroutines time to queue while the mock wake delay is running.
	time.Sleep(15 * time.Millisecond)
	if got := cd.acquires.Load() - beforeAcquires; got > 1 {
		t.Errorf("driver Acquire called %d times during herd, want <= 1", got)
	}

	// Eviction of the victim must have completed or be in progress without
	// interfering with the target's waiters.
	select {
	case err := <-evictDone:
		if err != nil {
			t.Fatalf("victim eviction: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("victim eviction timed out")
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("parallel acquire: %v", err)
	}
	if got := cd.acquires.Load() - beforeAcquires; got != 1 {
		t.Fatalf("driver Acquire calls during herd = %d, want exactly 1", got)
	}
	if got := cd.releases.Load() - beforeReleases; got != 0 {
		t.Fatalf("target unexpectedly released %d times during herd", got)
	}

	snap, ok := mgr.ModelSnapshot(modelID)
	if !ok {
		t.Fatal("target snapshot missing")
	}
	if snap.State != driver.StateActive {
		t.Fatalf("target state = %s, want Active", snap.State)
	}
	if snap.InFlight != n {
		t.Fatalf("inFlight = %d, want %d", snap.InFlight, n)
	}

	// Eviction must be refused while requests are in flight.
	if err := mgr.Evict(ctx, modelID, driver.StateSleepingL2); !errors.Is(err, ErrInFlight) {
		t.Fatalf("evict with inFlight error = %v, want ErrInFlight", err)
	}

	for i := 0; i < n; i++ {
		if err := mgr.Release(modelID); err != nil {
			t.Fatalf("release %d: %v", i, err)
		}
	}
	snap, _ = mgr.ModelSnapshot(modelID)
	if snap.InFlight != 0 {
		t.Fatalf("inFlight after releases = %d", snap.InFlight)
	}

	// Item is now evictable.
	if err := mgr.Evict(ctx, modelID, driver.StateSleepingL2); err != nil {
		t.Fatalf("evict after in-flight drained: %v", err)
	}
	snap, _ = mgr.ModelSnapshot(modelID)
	if snap.State != driver.StateSleepingL2 {
		t.Fatalf("target state after evict = %s, want SleepingL2", snap.State)
	}
}

func TestAcquireRespectsContextWhileQueued(t *testing.T) {
	mock := newMock(t, "slow", driver.MockOptions{WakeDelay: 500 * time.Millisecond})
	mgr := newTestManager(t, ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := mgr.Acquire(ctx, "slow", PriorityAPI)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Acquire error = %v, want DeadlineExceeded", err)
	}
	snap, _ := mgr.ModelSnapshot("slow")
	if snap.State != driver.StateStarting && snap.State != driver.StateUnloaded {
		t.Fatalf("unexpected state after cancelled acquire: %s", snap.State)
	}
	if snap.InFlight != 0 {
		t.Fatalf("inFlight leaked: %d", snap.InFlight)
	}
}

func TestPinnedNeverEvicts(t *testing.T) {
	p, err := driver.NewPinnedDriver(driver.PinnedOptions{
		ID:       "whisper",
		Endpoint: "http://127.0.0.1:9999",
	})
	if err != nil {
		t.Fatal(err)
	}
	mgr := newTestManager(t, ModelOptions{Driver: p, IdleTTL: time.Millisecond, StartupTimeout: time.Second})
	ctx := context.Background()

	if err := mgr.Evict(ctx, "whisper", driver.StateUnloaded); !errors.Is(err, ErrPinned) {
		t.Fatalf("evict pinned error = %v, want ErrPinned", err)
	}
	// idle sweeper must leave pinned models alone
	time.Sleep(5 * time.Millisecond)
	mgr.SweepIdle(ctx, time.Now())
	snap, _ := mgr.ModelSnapshot("whisper")
	if snap.State != driver.StateActive {
		t.Fatalf("pinned state = %s, want Active", snap.State)
	}
	endpoint, err := mgr.Acquire(ctx, "whisper", PriorityAPI)
	if err != nil || endpoint != "http://127.0.0.1:9999" {
		t.Fatalf("pinned Acquire = %q, %v", endpoint, err)
	}
	_ = mgr.Release("whisper")
}

func TestSweepIdleTransitions(t *testing.T) {
	mock := newMock(t, "idle", driver.MockOptions{})
	mgr := newTestManager(t, ModelOptions{Driver: mock, IdleTTL: 20 * time.Millisecond, StartupTimeout: time.Second})
	ctx := context.Background()

	if _, err := mgr.Acquire(ctx, "idle", PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("idle")
	mgr.SweepIdle(ctx, time.Now())
	snap, _ := mgr.ModelSnapshot("idle")
	if snap.State != driver.StateActive {
		t.Fatalf("swept too early: %s", snap.State)
	}
	time.Sleep(30 * time.Millisecond)
	mgr.SweepIdle(ctx, time.Now())
	snap, _ = mgr.ModelSnapshot("idle")
	if snap.State != driver.StateSleepingL1 {
		t.Fatalf("state after first TTL = %s, want SleepingL1", snap.State)
	}
	time.Sleep(30 * time.Millisecond)
	mgr.SweepIdle(ctx, time.Now())
	snap, _ = mgr.ModelSnapshot("idle")
	if snap.State != driver.StateSleepingL2 {
		t.Fatalf("state after second TTL = %s, want SleepingL2", snap.State)
	}
}

func TestStrictTransitionTable(t *testing.T) {
	valid := [][2]driver.State{
		{driver.StateUnloaded, driver.StateStarting},
		{driver.StateStarting, driver.StateActive},
		{driver.StateActive, driver.StateSleepingL1},
		{driver.StateActive, driver.StateSleepingL2},
		{driver.StateActive, driver.StateStopping},
		{driver.StateSleepingL1, driver.StateStarting},
		{driver.StateSleepingL1, driver.StateSleepingL2},
		{driver.StateSleepingL2, driver.StateStarting},
		{driver.StateStopping, driver.StateUnloaded},
	}
	for _, pair := range valid {
		if !canTransition(pair[0], pair[1]) {
			t.Errorf("expected valid transition %s -> %s", pair[0], pair[1])
		}
	}
	invalid := [][2]driver.State{
		{driver.StateUnloaded, driver.StateActive},
		{driver.StateUnloaded, driver.StateSleepingL2},
		{driver.StateActive, driver.StateStarting},
		{driver.StateSleepingL2, driver.StateSleepingL1},
		{driver.StateStopping, driver.StateStarting},
	}
	for _, pair := range invalid {
		if canTransition(pair[0], pair[1]) {
			t.Errorf("expected invalid transition %s -> %s", pair[0], pair[1])
		}
	}
}

func TestHandleUnexpectedExitResetsActiveAndDispatches(t *testing.T) {
	cd := &countingDriver{MockDriver: newMock(t, "crashy", driver.MockOptions{})}
	mgr := newTestManager(t, ModelOptions{Driver: cd, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second})
	var mu sync.Mutex
	var transitions [][2]driver.State
	mgr.SetOnStateChange(func(modelID string, from, to driver.State) {
		mu.Lock()
		transitions = append(transitions, [2]driver.State{from, to})
		mu.Unlock()
	})
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "crashy", PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("crashy")
	mgr.HandleUnexpectedExit("crashy", errors.New("boom"))
	snap, _ := mgr.ModelSnapshot("crashy")
	if snap.State != driver.StateUnloaded || snap.Endpoint != "" {
		t.Fatalf("after crash: state=%s endpoint=%q", snap.State, snap.Endpoint)
	}
	mu.Lock()
	found := false
	for _, tr := range transitions {
		if tr[0] == driver.StateActive && tr[1] == driver.StateUnloaded {
			found = true
		}
	}
	mu.Unlock()
	if !found {
		t.Fatalf("OnStateChange missing Active->Unloaded: %v", transitions)
	}
	// Next Acquire wakes cleanly.
	if _, err := mgr.Acquire(ctx, "crashy", PriorityAPI); err != nil {
		t.Fatalf("re-acquire after crash: %v", err)
	}
	_ = mgr.Release("crashy")
	snap, _ = mgr.ModelSnapshot("crashy")
	if snap.State != driver.StateActive {
		t.Fatalf("state after re-acquire = %s", snap.State)
	}
}

func TestSweepIdleUsesRestingTargetSelector(t *testing.T) {
	mock := newMock(t, "ram-low", driver.MockOptions{})
	mgr := newTestManager(t, ModelOptions{Driver: mock, IdleTTL: 20 * time.Millisecond, StartupTimeout: time.Second})
	mgr.SetRestingTargetSelector(func(ctx context.Context, snap ModelSnapshot) (driver.State, bool) {
		return driver.StateSleepingL2, true
	})
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "ram-low", PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("ram-low")
	base := time.Now()
	time.Sleep(25 * time.Millisecond)
	mgr.SweepIdle(ctx, time.Now())
	snap, _ := mgr.ModelSnapshot("ram-low")
	if snap.State != driver.StateSleepingL2 {
		t.Fatalf("state = %s, want SleepingL2 chosen by selector", snap.State)
	}
	_ = base
}

func TestSweepIdleTwoStageSleepL2TTL(t *testing.T) {
	mock := newMock(t, "two-stage", driver.MockOptions{})
	mgr := newTestManager(t, ModelOptions{
		Driver: mock, IdleTTL: 50 * time.Millisecond, SleepL2TTL: 200 * time.Millisecond, StartupTimeout: time.Second,
	})
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "two-stage", PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("two-stage")
	snap0, _ := mgr.ModelSnapshot("two-stage")
	base := snap0.LastUsed

	// Before IdleTTL: stays Active.
	mgr.SweepIdle(ctx, base.Add(40*time.Millisecond))
	snap, _ := mgr.ModelSnapshot("two-stage")
	if snap.State != driver.StateActive {
		t.Fatalf("at 40ms state = %s, want Active", snap.State)
	}
	// After IdleTTL: Active -> SleepingL1.
	mgr.SweepIdle(ctx, base.Add(60*time.Millisecond))
	snap, _ = mgr.ModelSnapshot("two-stage")
	if snap.State != driver.StateSleepingL1 {
		t.Fatalf("at 60ms state = %s, want SleepingL1", snap.State)
	}
	// Before SleepL2TTL: stays SleepingL1.
	l1Since := snap.StateSince
	mgr.SweepIdle(ctx, l1Since.Add(100*time.Millisecond))
	snap, _ = mgr.ModelSnapshot("two-stage")
	if snap.State != driver.StateSleepingL1 {
		t.Fatalf("at L1+100ms state = %s, want SleepingL1", snap.State)
	}
	// After SleepL2TTL: SleepingL1 -> SleepingL2.
	mgr.SweepIdle(ctx, l1Since.Add(220*time.Millisecond))
	snap, _ = mgr.ModelSnapshot("two-stage")
	if snap.State != driver.StateSleepingL2 {
		t.Fatalf("at L1+220ms state = %s, want SleepingL2", snap.State)
	}
}

type blockingAdmitter struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int64
}

func (b *blockingAdmitter) AdmitModel(ctx context.Context, modelID string, vramMB, hostRAMMB int64) error {
	b.calls.Add(1)
	select {
	case b.started <- struct{}{}:
	default:
	}
	<-b.release
	return nil
}

func TestOrphanWakeAbortsBeforeDriverAcquire(t *testing.T) {
	cd := &countingDriver{MockDriver: newMock(t, "orphan", driver.MockOptions{})}
	mgr := newTestManager(t, ModelOptions{Driver: cd, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second})
	adm := &blockingAdmitter{started: make(chan struct{}, 1), release: make(chan struct{})}
	mgr.SetAdmitter(adm)

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		_, err := mgr.Acquire(ctx, "orphan", PriorityAPI)
		errCh <- err
	}()
	select {
	case <-adm.started:
	case <-time.After(time.Second):
		t.Fatal("admitter not reached")
	}
	// Wait for the single waiter to cancel/time out.
	if err := <-errCh; err == nil {
		t.Fatal("expected acquire cancellation error")
	}
	// Release admission; runWake must notice there are no waiters and abort
	// before calling driver.Acquire.
	close(adm.release)
	time.Sleep(80 * time.Millisecond)
	if got := cd.acquires.Load(); got != 0 {
		t.Fatalf("driver Acquire called %d times for orphan wake, want 0", got)
	}
	snap, _ := mgr.ModelSnapshot("orphan")
	if snap.State != driver.StateUnloaded {
		t.Fatalf("state = %s, want Unloaded after orphan abort", snap.State)
	}
	if snap.InFlight != 0 {
		t.Fatalf("inFlight = %d, want 0", snap.InFlight)
	}
}

func TestMaxQueueDepthRejectsNonInteractiveButAllowsInteractive(t *testing.T) {
	mock := newMock(t, "capped", driver.MockOptions{WakeDelay: 300 * time.Millisecond})
	mgr := newTestManager(t, ModelOptions{
		Driver: mock, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second, MaxQueueDepth: 2,
	})
	ctx := context.Background()

	// First waiter starts the wake (Starting).
	firstDone := make(chan error, 1)
	go func() {
		ep, err := mgr.Acquire(ctx, "capped", PriorityAPI)
		if err == nil && ep == "" {
			err = errors.New("empty endpoint")
		}
		if err == nil {
			_ = mgr.Release("capped")
		}
		firstDone <- err
	}()
	deadline := time.Now().Add(time.Second)
	for {
		snap, _ := mgr.ModelSnapshot("capped")
		if snap.State == driver.StateStarting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never started (state=%s)", snap.State)
		}
		time.Sleep(2 * time.Millisecond)
	}
	// Second non-interactive waiter fits in the queue cap (len 1 -> 2).
	secondDone := make(chan error, 1)
	go func() {
		ep, err := mgr.Acquire(ctx, "capped", PriorityAPI)
		if err == nil && ep == "" {
			err = errors.New("empty endpoint")
		}
		if err == nil {
			_ = mgr.Release("capped")
		}
		secondDone <- err
	}()
	deadline = time.Now().Add(time.Second)
	for {
		snap, _ := mgr.ModelSnapshot("capped")
		if snap.Queued == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("second waiter never queued (queued=%d state=%s)", snap.Queued, snap.State)
		}
		time.Sleep(2 * time.Millisecond)
	}
	// Third non-interactive waiter is rejected immediately.
	if _, err := mgr.Acquire(ctx, "capped", PriorityBatch); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("third waiter error = %v, want ErrQueueFull", err)
	}
	// Interactive waiter bypasses the cap.
	interDone := make(chan error, 1)
	go func() {
		ep, err := mgr.Acquire(ctx, "capped", PriorityInteractive)
		if err == nil && ep == "" {
			err = errors.New("empty endpoint")
		}
		if err == nil {
			_ = mgr.Release("capped")
		}
		interDone <- err
	}()
	for _, ch := range []chan error{firstDone, secondDone, interDone} {
		if err := <-ch; err != nil {
			t.Fatalf("waiter failed: %v", err)
		}
	}
}

func TestManagerWakeLeavesInFlightZero(t *testing.T) {
	mock := newMock(t, "warmer", driver.MockOptions{})
	mgr := newTestManager(t, ModelOptions{Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second})
	if err := mgr.Wake(context.Background(), "warmer", PriorityInteractive); err != nil {
		t.Fatalf("Wake: %v", err)
	}
	snap, _ := mgr.ModelSnapshot("warmer")
	if snap.State != driver.StateActive {
		t.Fatalf("state = %s, want Active", snap.State)
	}
	if snap.InFlight != 0 {
		t.Fatalf("inFlight = %d, want 0", snap.InFlight)
	}
}

type recordingPriorityAdmitter struct {
	params AdmitParams
	calls  int
}

func (r *recordingPriorityAdmitter) AdmitModel(ctx context.Context, modelID string, vramMB, hostRAMMB int64) error {
	r.calls++
	_, err := r.AdmitWithParams(ctx, AdmitParams{ModelID: modelID, VRAMMB: vramMB, HostRAMMB: hostRAMMB, Priority: PriorityAPI})
	return err
}

func (r *recordingPriorityAdmitter) AdmitWithParams(ctx context.Context, params AdmitParams) (string, error) {
	r.calls++
	r.params = params
	if params.OnAdmitted != nil {
		if err := params.OnAdmitted("1"); err != nil {
			return "", err
		}
	}
	return "1", nil
}

func TestManagerPassesPriorityAndGPUToPriorityAdmitter(t *testing.T) {
	mock := newMock(t, "prio-model", driver.MockOptions{})
	mgr := newTestManager(t, ModelOptions{
		Driver: mock, IdleTTL: time.Minute, StartupTimeout: time.Second,
		GPU: "name:A4500",
	})
	adm := &recordingPriorityAdmitter{}
	mgr.SetAdmitter(adm)
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "prio-model", PriorityInteractive); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("prio-model")
	if adm.params.Priority != PriorityInteractive {
		t.Fatalf("priority = %v, want interactive", adm.params.Priority)
	}
	if adm.params.GPU != "name:A4500" {
		t.Fatalf("gpu = %q, want name:A4500", adm.params.GPU)
	}
	if adm.params.ModelID != "prio-model" {
		t.Fatalf("modelID = %q", adm.params.ModelID)
	}
	snap, _ := mgr.ModelSnapshot("prio-model")
	if snap.GPU != "1" {
		t.Fatalf("snapshot resolved GPU = %q, want 1", snap.GPU)
	}
	if mgr.ModelGPU("prio-model") != "1" {
		t.Fatalf("ModelGPU = %q, want 1", mgr.ModelGPU("prio-model"))
	}
}

type closingDriver struct {
	*driver.MockDriver
	closeErr   error
	closeCalls atomic.Int64
}

func (c *closingDriver) Close(context.Context) error {
	c.closeCalls.Add(1)
	return c.closeErr
}

func reloadModelConfig(name string, idle, sleepL2 time.Duration) *config.ModelConfig {
	return &config.ModelConfig{
		Name:       name,
		Engine:     config.EngineMock,
		IdleTTL:    config.NewDuration(idle),
		SleepL2TTL: config.NewDuration(sleepL2),
	}
}

func TestApplyReloadAddRemoveHardSoft(t *testing.T) {
	ctx := context.Background()
	keep := newMock(t, "keep", driver.MockOptions{})
	removeOld := &closingDriver{MockDriver: newMock(t, "remove", driver.MockOptions{})}
	hardOld := &closingDriver{MockDriver: newMock(t, "hard", driver.MockOptions{})}
	soft := newMock(t, "soft", driver.MockOptions{})
	mgr := newTestManager(t,
		ModelOptions{Driver: keep, IdleTTL: time.Minute, SleepL2TTL: time.Minute},
		ModelOptions{Driver: removeOld, IdleTTL: time.Minute, SleepL2TTL: time.Minute},
		ModelOptions{Driver: hardOld, IdleTTL: time.Minute, SleepL2TTL: time.Minute},
		ModelOptions{Driver: soft, IdleTTL: time.Minute, SleepL2TTL: time.Minute},
	)

	addDrv := newMock(t, "add", driver.MockOptions{})
	hardNew := &closingDriver{MockDriver: newMock(t, "hard", driver.MockOptions{})}
	plan := &config.Plan{
		Added: []config.ModelChange{{
			ID: "add", Kind: "add", New: reloadModelConfig("add", 2*time.Minute, 3*time.Minute),
		}},
		Removed: []config.ModelChange{{
			ID: "remove", Kind: "remove", Old: reloadModelConfig("remove", time.Minute, time.Minute),
		}},
		Updated: []config.ModelChange{
			{
				ID: "hard", Kind: "hard",
				Old: reloadModelConfig("hard", time.Minute, time.Minute),
				New: reloadModelConfig("hard", 4*time.Minute, 5*time.Minute),
			},
			{
				ID: "soft", Kind: "soft",
				Old: reloadModelConfig("soft", time.Minute, time.Minute),
				New: reloadModelConfig("soft", 6*time.Minute, 7*time.Minute),
			},
		},
		Unchanged: 1,
	}
	built := map[string]driver.EngineDriver{"add": addDrv, "hard": hardNew}
	if err := mgr.ApplyReload(plan, built); err != nil {
		t.Fatalf("ApplyReload: %v", err)
	}

	if mgr.HasModel("remove") {
		t.Fatal("removed model still present")
	}
	if !mgr.HasModel("add") {
		t.Fatal("added model missing")
	}
	added, err := mgr.get("add")
	if err != nil {
		t.Fatalf("get add: %v", err)
	}
	if added.driver != addDrv {
		t.Fatal("added model does not use built driver")
	}
	if state, _ := mgr.ModelState("add"); state != driver.StateUnloaded {
		t.Fatalf("added state = %s, want Unloaded", state)
	}
	hard, _ := mgr.get("hard")
	if hard.driver != hardNew {
		t.Fatal("hard-changed model did not install new driver")
	}
	if got := time.Duration(hard.idleTTL.Load()); got != 4*time.Minute {
		t.Fatalf("hard idleTTL = %v", got)
	}
	softModel, _ := mgr.get("soft")
	if got := time.Duration(softModel.sleepL2TTL.Load()); got != 7*time.Minute {
		t.Fatalf("soft sleepL2TTL = %v", got)
	}
	if removeOld.closeCalls.Load() != 1 || hardOld.closeCalls.Load() != 1 {
		t.Fatalf("old drivers close calls: remove=%d hard=%d, want 1 each",
			removeOld.closeCalls.Load(), hardOld.closeCalls.Load())
	}
	wantOrder := []string{"keep", "hard", "soft", "add"}
	gotOrder := mgr.ModelIDs()
	if len(gotOrder) != len(wantOrder) {
		t.Fatalf("order = %v, want %v", gotOrder, wantOrder)
	}
	for i := range wantOrder {
		if gotOrder[i] != wantOrder[i] {
			t.Fatalf("order = %v, want %v", gotOrder, wantOrder)
		}
	}
	_ = ctx
}

func TestApplyReloadStructuralRecheckRejectsActive(t *testing.T) {
	ctx := context.Background()
	oldDrv := newMock(t, "hard", driver.MockOptions{})
	addedDrv := newMock(t, "added", driver.MockOptions{})
	mgr := newTestManager(t, ModelOptions{Driver: oldDrv, IdleTTL: time.Minute, StartupTimeout: time.Second})
	if _, err := mgr.Acquire(ctx, "hard", PriorityAPI); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if err := mgr.Release("hard"); err != nil {
		t.Fatalf("release: %v", err)
	}
	if state, _ := mgr.ModelState("hard"); state != driver.StateActive {
		t.Fatalf("state = %s, want Active", state)
	}

	newHard := newMock(t, "hard", driver.MockOptions{})
	plan := &config.Plan{
		Added: []config.ModelChange{{ID: "added", Kind: "add", New: reloadModelConfig("added", time.Minute, time.Minute)}},
		Updated: []config.ModelChange{{
			ID: "hard", Kind: "hard",
			Old: reloadModelConfig("hard", time.Minute, time.Minute),
			New: reloadModelConfig("hard", 2*time.Minute, 2*time.Minute),
		}},
	}
	err := mgr.ApplyReload(plan, map[string]driver.EngineDriver{"added": addedDrv, "hard": newHard})
	if err == nil {
		t.Fatal("ApplyReload succeeded on Active model, want rejection")
	}
	var stateErr *ReloadStateError
	if !errors.As(err, &stateErr) {
		t.Fatalf("error = %T %v, want *ReloadStateError", err, err)
	}
	if stateErr.ModelID != "hard" {
		t.Fatalf("error model = %q, want hard", stateErr.ModelID)
	}
	if mgr.HasModel("added") {
		t.Fatal("atomic reject still added model")
	}
	model, _ := mgr.get("hard")
	if model.driver != oldDrv {
		t.Fatal("atomic reject replaced driver")
	}
}

func TestApplyReloadSoftAllowedWhileInFlight(t *testing.T) {
	ctx := context.Background()
	live := newMock(t, "live", driver.MockOptions{})
	addDrv := newMock(t, "add", driver.MockOptions{})
	mgr := newTestManager(t, ModelOptions{Driver: live, IdleTTL: time.Minute, StartupTimeout: time.Second})
	if _, err := mgr.Acquire(ctx, "live", PriorityAPI); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	plan := &config.Plan{
		Added: []config.ModelChange{{ID: "add", Kind: "add", New: reloadModelConfig("add", time.Minute, time.Minute)}},
		Updated: []config.ModelChange{{
			ID: "live", Kind: "soft",
			Old: reloadModelConfig("live", time.Minute, time.Minute),
			New: reloadModelConfig("live", 2*time.Minute, 3*time.Minute),
		}},
	}
	if err := mgr.ApplyReload(plan, map[string]driver.EngineDriver{"add": addDrv}); err != nil {
		t.Fatalf("ApplyReload soft with in-flight: %v", err)
	}
	snap, _ := mgr.ModelSnapshot("live")
	if snap.InFlight != 1 {
		t.Fatalf("in-flight = %d, want 1", snap.InFlight)
	}
	if snap.State != driver.StateActive {
		t.Fatalf("state = %s, want Active", snap.State)
	}
	if model, _ := mgr.get("live"); time.Duration(model.idleTTL.Load()) != 2*time.Minute {
		t.Fatal("soft TTL not applied")
	}
	if err := mgr.Release("live"); err != nil {
		t.Fatalf("release: %v", err)
	}
	if snap, _ := mgr.ModelSnapshot("live"); snap.InFlight != 0 {
		t.Fatalf("in-flight after release = %d, want 0", snap.InFlight)
	}
}

func TestApplyReloadCloseFailureTolerated(t *testing.T) {
	drv := &closingDriver{
		MockDriver: newMock(t, "removed", driver.MockOptions{}),
		closeErr:   errors.New("close boom"),
	}
	mgr := newTestManager(t, ModelOptions{Driver: drv, IdleTTL: time.Minute})
	plan := &config.Plan{Removed: []config.ModelChange{{
		ID: "removed", Kind: "remove", Old: reloadModelConfig("removed", time.Minute, time.Minute),
	}}}
	if err := mgr.ApplyReload(plan, nil); err != nil {
		t.Fatalf("ApplyReload with failing Close: %v", err)
	}
	if drv.closeCalls.Load() != 1 {
		t.Fatalf("close calls = %d, want 1", drv.closeCalls.Load())
	}
	if mgr.HasModel("removed") {
		t.Fatal("model still present")
	}
}

func TestApplyReloadMissingBuiltDriverRejectsAtomically(t *testing.T) {
	oldDrv := newMock(t, "m", driver.MockOptions{})
	mgr := newTestManager(t, ModelOptions{Driver: oldDrv, IdleTTL: time.Minute})
	plan := &config.Plan{
		Added: []config.ModelChange{{ID: "add", Kind: "add", New: reloadModelConfig("add", time.Minute, time.Minute)}},
		Updated: []config.ModelChange{{
			ID: "m", Kind: "hard",
			Old: reloadModelConfig("m", time.Minute, time.Minute),
			New: reloadModelConfig("m", 2*time.Minute, 2*time.Minute),
		}},
	}
	if err := mgr.ApplyReload(plan, map[string]driver.EngineDriver{"add": newMock(t, "add", driver.MockOptions{})}); err == nil {
		t.Fatal("ApplyReload succeeded without hard driver, want error")
	}
	if mgr.HasModel("add") {
		t.Fatal("missing-driver rejection mutated manager")
	}
	if model, _ := mgr.get("m"); model.driver != oldDrv {
		t.Fatal("missing-driver rejection replaced driver")
	}
}

func TestApplyReloadTTLAtomicRace(t *testing.T) {
	ctx := context.Background()
	drv := newMock(t, "m", driver.MockOptions{})
	mgr := newTestManager(t, ModelOptions{Driver: drv, IdleTTL: time.Millisecond, StartupTimeout: time.Second})
	if _, err := mgr.Acquire(ctx, "m", PriorityAPI); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if err := mgr.Release("m"); err != nil {
		t.Fatalf("release: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			idle := time.Millisecond
			if i%2 == 0 {
				idle = time.Hour
			}
			plan := &config.Plan{Updated: []config.ModelChange{{
				ID: "m", Kind: "soft",
				Old: reloadModelConfig("m", time.Millisecond, time.Millisecond),
				New: reloadModelConfig("m", idle, idle),
			}}}
			if err := mgr.ApplyReload(plan, nil); err != nil {
				t.Errorf("ApplyReload: %v", err)
				return
			}
		}
	}()
	for i := 0; i < 500; i++ {
		mgr.SweepIdle(ctx, time.Now().Add(time.Hour))
	}
	<-done
}

func TestApplyReloadWarmupRace(t *testing.T) {
	ctx := context.Background()
	drv := newMock(t, "m", driver.MockOptions{WakeDelay: time.Millisecond})
	mgr := newTestManager(t, ModelOptions{Driver: drv, IdleTTL: time.Minute, StartupTimeout: time.Second})
	warmup := &config.WarmupConfig{Path: "/health", Method: "GET", Timeout: config.NewDuration(time.Second)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			var w *config.WarmupConfig
			if i%2 == 0 {
				w = warmup
			}
			newCfg := reloadModelConfig("m", time.Minute, time.Minute)
			newCfg.Warmup = w
			plan := &config.Plan{Updated: []config.ModelChange{{
				ID: "m", Kind: "soft",
				Old: reloadModelConfig("m", time.Minute, time.Minute),
				New: newCfg,
			}}}
			if err := mgr.ApplyReload(plan, nil); err != nil {
				t.Errorf("ApplyReload: %v", err)
				return
			}
		}
	}()
	for i := 0; i < 100; i++ {
		if err := mgr.Wake(ctx, "m", PriorityAPI); err != nil {
			t.Fatalf("wake: %v", err)
		}
	}
	<-done
}

func TestApplyReloadAddPinnedSeedsActive(t *testing.T) {
	pinned, err := driver.NewPinnedDriver(driver.PinnedOptions{
		ID:                "pinned-add",
		Endpoint:          "http://127.0.0.1:9999",
		VRAMRequiredMB:    1024,
		HostRAMRequiredMB: 1024,
	})
	if err != nil {
		t.Fatalf("NewPinnedDriver: %v", err)
	}
	mgr := newTestManager(t, ModelOptions{Driver: newMock(t, "alpha", driver.MockOptions{})})
	mc := &config.ModelConfig{
		Name:   "pinned-add",
		Engine: config.EnginePinned,
		Pinned: true,
	}
	plan := &config.Plan{Added: []config.ModelChange{{ID: "pinned-add", Kind: "add", New: mc}}}
	if err := mgr.ApplyReload(plan, map[string]driver.EngineDriver{"pinned-add": pinned}); err != nil {
		t.Fatalf("ApplyReload: %v", err)
	}
	snap, ok := mgr.ModelSnapshot("pinned-add")
	if !ok {
		t.Fatal("pinned model missing")
	}
	if snap.State != driver.StateActive {
		t.Fatalf("pinned added state = %s, want Active", snap.State)
	}
	if !snap.Pinned {
		t.Fatal("pinned added snapshot Pinned = false, want true")
	}
	if snap.Endpoint != "http://127.0.0.1:9999" {
		t.Fatalf("pinned added endpoint = %q", snap.Endpoint)
	}
}
