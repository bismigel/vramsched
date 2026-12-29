package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/bismigel/vramsched/internal/driver"
	"github.com/bismigel/vramsched/internal/manager"
	"github.com/bismigel/vramsched/internal/telemetry"
)

type collectorFunc func(ctx context.Context) (telemetry.Snapshot, error)

func (f collectorFunc) Collect(ctx context.Context) (telemetry.Snapshot, error) { return f(ctx) }

func newEvictTestManager(t *testing.T, models ...manager.ModelOptions) *manager.Manager {
	t.Helper()
	mgr, err := manager.NewManager(manager.ManagerOptions{
		Models: models,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = mgr.Close(ctx)
	})
	return mgr
}

func TestEvictorSwapsLRUModelAndWaitsForVRAM(t *testing.T) {
	const totalVRAM = 24 * 1024
	// The victim needs 20 GB, target needs 22 GB. MemAvailable is controllable
	// to test L1 vs L2 selection.
	makeCollector := func(mgr *manager.Manager, memAvailable func() int64) telemetry.Collector {
		return collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
			var used int64
			for _, s := range mgr.Snapshots() {
				if s.State == driver.StateActive {
					used += s.VRAMRequiredMB
				}
			}
			free := int64(totalVRAM) - used
			return telemetry.Snapshot{
				GPUVendor:      "nvidia",
				GPUAvailable:   true,
				VRAMTotalMB:    totalVRAM,
				VRAMUsedMB:     used,
				VRAMFreeMB:     free,
				MemTotalMB:     64 * 1024,
				MemAvailableMB: memAvailable(),
			}, nil
		})
	}

	tests := []struct {
		name       string
		memAvail   int64
		wantVictim driver.State
	}{
		{name: "plenty RAM uses L1", memAvail: 48 * 1024, wantVictim: driver.StateSleepingL1},
		{name: "low RAM uses L2", memAvail: 2 * 1024, wantVictim: driver.StateSleepingL2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vd, err := driver.NewMockDriver("big-20g", driver.MockOptions{
				WakeDelay: 1 * time.Millisecond, SleepDelay: 20 * time.Millisecond,
				VRAMRequiredMB: 20 * 1024, HostRAMRequiredMB: 20 * 1024,
			})
			if err != nil {
				t.Fatal(err)
			}
			td, err := driver.NewMockDriver("target-22g", driver.MockOptions{
				WakeDelay: 1 * time.Millisecond, SleepDelay: 1 * time.Millisecond,
				VRAMRequiredMB: 22 * 1024, HostRAMRequiredMB: 0,
			})
			if err != nil {
				t.Fatal(err)
			}
			mgr := newEvictTestManager(t,
				manager.ModelOptions{Driver: vd, IdleTTL: time.Minute, StartupTimeout: 5 * time.Second},
				manager.ModelOptions{Driver: td, IdleTTL: time.Minute, StartupTimeout: 5 * time.Second},
			)
			mem := int64(48 * 1024)
			evictor := NewEvictor(mgr, EvictorOptions{
				Collector:      makeCollector(mgr, func() int64 { return mem }),
				PollInterval:   5 * time.Millisecond,
				SafetyMarginMB: 512,
				RAMBufferMB:    1024,
				Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			mgr.SetAdmitter(evictor)
			ctx := context.Background()

			// Start victim so it is Active and uses 20 GB (with enough host RAM to
			// admit it). Then switch host RAM to the test scenario's value so the
			// resting-target decision for the victim is exercised.
			if _, err := mgr.Acquire(ctx, "big-20g", manager.PriorityBatch); err != nil {
				t.Fatalf("acquire victim: %v", err)
			}
			_ = mgr.Release("big-20g")
			mem = tc.memAvail

			// Request 22 GB target: evictor must sleep victim and then wake target.
			if _, err := mgr.Acquire(ctx, "target-22g", manager.PriorityInteractive); err != nil {
				t.Fatalf("acquire target: %v", err)
			}
			_ = mgr.Release("target-22g")
			vsnap, _ := mgr.ModelSnapshot("big-20g")
			if vsnap.State != tc.wantVictim {
				t.Fatalf("victim state = %s, want %s", vsnap.State, tc.wantVictim)
			}
			tsnap, _ := mgr.ModelSnapshot("target-22g")
			if tsnap.State != driver.StateActive {
				t.Fatalf("target state = %s, want Active", tsnap.State)
			}
		})
	}
}

func TestEvictorSkipsPinnedAndInFlight(t *testing.T) {
	victim, err := driver.NewMockDriver("busy", driver.MockOptions{VRAMRequiredMB: 20480})
	if err != nil {
		t.Fatal(err)
	}
	target, err := driver.NewMockDriver("need", driver.MockOptions{VRAMRequiredMB: 22528})
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := driver.NewPinnedDriver(driver.PinnedOptions{ID: "whisper", Endpoint: "http://127.0.0.1:1", VRAMRequiredMB: 4096})
	if err != nil {
		t.Fatal(err)
	}
	mgr := newEvictTestManager(t,
		manager.ModelOptions{Driver: victim, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: target, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: pinned, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		var used int64
		for _, s := range mgr.Snapshots() {
			if s.State == driver.StateActive {
				used += s.VRAMRequiredMB
			}
		}
		return telemetry.Snapshot{
			GPUAvailable: true, GPUVendor: "nvidia",
			VRAMTotalMB: 24 * 1024, VRAMUsedMB: used, VRAMFreeMB: 24*1024 - used,
			MemAvailableMB: 64 * 1024,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	mgr.SetAdmitter(nil) // avoid recursion during setup
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "busy", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	// keep busy in-flight while attempting admission for a new model
	checkCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
	defer cancel()
	err = evictor.EnsureFree(checkCtx, 22528, "need")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("EnsureFree error = %v, want DeadlineExceeded (busy in-flight and pinned must not be evicted)", err)
	}
	snap, _ := mgr.ModelSnapshot("busy")
	if snap.State != driver.StateActive {
		t.Fatalf("busy state = %s, must stay Active while in-flight", snap.State)
	}
	_ = mgr.Release("busy")
}

// TestEvictorConcurrentLRU verifies candidate ordering is least-recently-used.
func TestEvictorConcurrentLRU(t *testing.T) {
	a, _ := driver.NewMockDriver("old", driver.MockOptions{VRAMRequiredMB: 10240})
	b, _ := driver.NewMockDriver("new", driver.MockOptions{VRAMRequiredMB: 10240})
	c, _ := driver.NewMockDriver("target", driver.MockOptions{VRAMRequiredMB: 8192})
	mgr := newEvictTestManager(t,
		manager.ModelOptions{Driver: a, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: b, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: c, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	var mu sync.Mutex
	freeOverride := int64(-1)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		var used int64
		for _, s := range mgr.Snapshots() {
			if s.State == driver.StateActive {
				used += s.VRAMRequiredMB
			}
		}
		free := int64(24*1024) - used
		mu.Lock()
		if freeOverride >= 0 {
			free = freeOverride
		}
		mu.Unlock()
		return telemetry.Snapshot{GPUAvailable: true, VRAMTotalMB: 24576, VRAMFreeMB: free, MemAvailableMB: 64 * 1024}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	mgr.SetAdmitter(evictor)
	ctx := context.Background()
	for _, id := range []string{"old", "new"} {
		if _, err := mgr.Acquire(ctx, id, manager.PriorityAPI); err != nil {
			t.Fatal(err)
		}
		_ = mgr.Release(id)
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := mgr.Acquire(ctx, "target", manager.PriorityAPI); err != nil {
		t.Fatalf("acquire target: %v", err)
	}
	oldSnap, _ := mgr.ModelSnapshot("old")
	newSnap, _ := mgr.ModelSnapshot("new")
	if oldSnap.State == driver.StateActive {
		t.Fatalf("LRU old model was not evicted (old=%s new=%s)", oldSnap.State, newSnap.State)
	}
	if newSnap.State != driver.StateActive {
		t.Fatalf("newer model should remain Active, got %s", newSnap.State)
	}
}

func TestEvictorScopesEvictionAndCapacityPerGPU(t *testing.T) {
	victim1, _ := driver.NewMockDriver("victim-gpu1", driver.MockOptions{VRAMRequiredMB: 4500})
	target1, _ := driver.NewMockDriver("target-gpu1", driver.MockOptions{VRAMRequiredMB: 4500})
	gpu0model, _ := driver.NewMockDriver("model-gpu0", driver.MockOptions{VRAMRequiredMB: 16000})
	mgr := newEvictTestManager(t,
		manager.ModelOptions{Driver: victim1, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second, NodeSelector: map[string]string{"gpu": "1"}},
		manager.ModelOptions{Driver: target1, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second, NodeSelector: map[string]string{"gpu": "1"}},
		manager.ModelOptions{Driver: gpu0model, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second, NodeSelector: map[string]string{"gpu": "0"}},
	)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		var used0, used1 int64
		for _, s := range mgr.Snapshots() {
			if s.State != driver.StateActive {
				continue
			}
			if s.NodeSelector["gpu"] == "0" {
				used0 += s.VRAMRequiredMB
			} else {
				used1 += s.VRAMRequiredMB
			}
		}
		g0 := telemetry.GPUDevice{Index: 0, Name: "RTX A4500", Vendor: "nvidia", VRAMTotalMB: 20470, VRAMUsedMB: used0, VRAMFreeMB: 20470 - used0}
		g1 := telemetry.GPUDevice{Index: 1, Name: "GTX 1660 SUPER", Vendor: "nvidia", VRAMTotalMB: 6144, VRAMUsedMB: used1, VRAMFreeMB: 6144 - used1}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true,
			VRAMTotalMB: 26614, VRAMUsedMB: used0 + used1, VRAMFreeMB: 26614 - used0 - used1,
			GPUs:           []telemetry.GPUDevice{g0, g1},
			MemTotalMB:     65536,
			MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	ctx := context.Background()
	// Activate victim on GPU1 and model on GPU0 without admission interference.
	if _, err := mgr.Acquire(ctx, "victim-gpu1", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("victim-gpu1")
	if _, err := mgr.Acquire(ctx, "model-gpu0", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("model-gpu0")

	mgr.SetAdmitter(evictor)
	if _, err := evictor.Admit(ctx, AdmissionRequest{ModelID: "target-gpu1", GPU: "1", VRAMMB: 4500, Priority: manager.PriorityInteractive}); err != nil {
		t.Fatalf("admit target-gpu1: %v", err)
	}

	v1, _ := mgr.ModelSnapshot("victim-gpu1")
	g0, _ := mgr.ModelSnapshot("model-gpu0")
	if v1.State == driver.StateActive {
		t.Fatalf("victim-gpu1 should have been evicted on GPU1 (state=%s)", v1.State)
	}
	if g0.State != driver.StateActive {
		t.Fatalf("model-gpu0 on GPU0 must NOT be evicted (state=%s)", g0.State)
	}
}

func TestEvictorAccountsStartingVRAM(t *testing.T) {
	a, _ := driver.NewMockDriver("model-a", driver.MockOptions{WakeDelay: 250 * time.Millisecond, VRAMRequiredMB: 14336})
	b, _ := driver.NewMockDriver("model-b", driver.MockOptions{VRAMRequiredMB: 14336})
	mgr := newEvictTestManager(t,
		manager.ModelOptions{Driver: a, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second},
		manager.ModelOptions{Driver: b, IdleTTL: time.Minute, StartupTimeout: 2 * time.Second},
	)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 20470, VRAMFreeMB: 20470}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 20470, VRAMFreeMB: 20470,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	ctx := context.Background()
	// Start model-a with no admitter so it enters Starting (sleeping in wake delay).
	done := make(chan error, 1)
	go func() {
		_, err := mgr.Acquire(ctx, "model-a", manager.PriorityAPI)
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for {
		snap, _ := mgr.ModelSnapshot("model-a")
		if snap.State == driver.StateStarting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("model-a never reached Starting (state=%s)", snap.State)
		}
		time.Sleep(5 * time.Millisecond)
	}
	// While model-a is Starting (14 GB pending on a 20 GB GPU), model-b must
	// not also be admitted concurrently.
	admCtx, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancel()
	if _, err := evictor.Admit(admCtx, AdmissionRequest{ModelID: "model-b", VRAMMB: 14336, Priority: manager.PriorityAPI}); err == nil {
		t.Fatal("second 14GB admission succeeded while first model was Starting")
	}
	if err := <-done; err != nil {
		t.Fatalf("model-a acquire: %v", err)
	}
	_ = mgr.Release("model-a")
}

func TestEvictorCrossModelPriorityQueue(t *testing.T) {
	mgr := newEvictTestManager(t)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 20470, VRAMFreeMB: 20470}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 20470, VRAMFreeMB: 20470,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	ctx := context.Background()
	holderEntered := make(chan struct{})
	releaseHolder := make(chan struct{})
	go func() {
		_, _ = evictor.Admit(ctx, AdmissionRequest{
			ModelID: "holder", GPU: "0", VRAMMB: 1024, Priority: manager.PriorityAPI,
			OnAdmitted: func(string) error {
				close(holderEntered)
				<-releaseHolder
				return nil
			},
		})
	}()
	<-holderEntered

	var mu sync.Mutex
	var order []string
	record := func(name string) func(string) error {
		return func(string) error {
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			return nil
		}
	}
	batchDone := make(chan error, 1)
	go func() {
		_, err := evictor.Admit(ctx, AdmissionRequest{ModelID: "batch-model", GPU: "0", VRAMMB: 1024, Priority: manager.PriorityBatch, OnAdmitted: record("batch")})
		batchDone <- err
	}()
	// Give batch a head start in the queue.
	time.Sleep(30 * time.Millisecond)
	interDone := make(chan error, 1)
	go func() {
		_, err := evictor.Admit(ctx, AdmissionRequest{ModelID: "interactive-model", GPU: "0", VRAMMB: 1024, Priority: manager.PriorityInteractive, OnAdmitted: record("interactive")})
		interDone <- err
	}()
	time.Sleep(30 * time.Millisecond)
	close(releaseHolder)
	if err := <-batchDone; err != nil {
		t.Fatalf("batch admit: %v", err)
	}
	if err := <-interDone; err != nil {
		t.Fatalf("interactive admit: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "interactive" || order[1] != "batch" {
		t.Fatalf("admission order = %v, want [interactive batch]", order)
	}
}

func TestEvictorFailsFastWhenPermanentlyBlocked(t *testing.T) {
	mgr := newEvictTestManager(t)
	// External process holds 16 GB on a 20 GB GPU; no schedulable models.
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 20470, VRAMUsedMB: 16000, VRAMFreeMB: 4470}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 20470, VRAMUsedMB: 16000, VRAMFreeMB: 4470,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	start := time.Now()
	_, err := evictor.Admit(context.Background(), AdmissionRequest{ModelID: "too-big", VRAMMB: 10000, Priority: manager.PriorityAPI})
	if !errors.Is(err, ErrInsufficientVRAM) {
		t.Fatalf("error = %v, want ErrInsufficientVRAM", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("blocked admission took %v; want fail-fast", elapsed)
	}
	// Request larger than the GPU total also fails fast.
	start = time.Now()
	_, err = evictor.Admit(context.Background(), AdmissionRequest{ModelID: "impossible", VRAMMB: 30000, Priority: manager.PriorityAPI})
	if !errors.Is(err, ErrInsufficientVRAM) {
		t.Fatalf("impossible fit error = %v, want ErrInsufficientVRAM", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("impossible fit took %v; want fail-fast", elapsed)
	}
}

func TestEvictorInsufficientRAMFailFastAndDemotion(t *testing.T) {
	a, _ := driver.NewMockDriver("l1-victim", driver.MockOptions{VRAMRequiredMB: 4096, HostRAMRequiredMB: 4096})
	b, _ := driver.NewMockDriver("ram-target", driver.MockOptions{VRAMRequiredMB: 1024, HostRAMRequiredMB: 0})
	mgr := newEvictTestManager(t,
		manager.ModelOptions{Driver: a, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: b, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	memAvail := int64(48 * 1024)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 8192, VRAMFreeMB: 8192,
			MemTotalMB: 65536, MemAvailableMB: memAvail,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "l1-victim", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("l1-victim")
	if err := mgr.Evict(ctx, "l1-victim", driver.StateSleepingL1); err != nil {
		t.Fatal(err)
	}
	// No SleepingL1 -> fail fast ErrInsufficientRAM.
	memAvail = 1024
	if _, err := evictor.Admit(ctx, AdmissionRequest{ModelID: "ram-target", VRAMMB: 1024, HostRAMMB: 4096}); !errors.Is(err, ErrInsufficientRAM) {
		t.Fatalf("error = %v, want ErrInsufficientRAM", err)
	}
	// Simulate RAM freeing when victim is demoted to L2.
	collector2 := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		snap, _ := mgr.ModelSnapshot("l1-victim")
		if snap.State == driver.StateSleepingL1 {
			return telemetry.Snapshot{GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 8192, VRAMFreeMB: 8192, MemTotalMB: 65536, MemAvailableMB: 1024}, nil
		}
		return telemetry.Snapshot{GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 8192, VRAMFreeMB: 8192, MemTotalMB: 65536, MemAvailableMB: 16384}, nil
	})
	evictor2 := NewEvictor(mgr, EvictorOptions{Collector: collector2, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if _, err := evictor2.Admit(ctx, AdmissionRequest{ModelID: "ram-target", VRAMMB: 1024, HostRAMMB: 4096}); err != nil {
		t.Fatalf("Admit after L1 demotion: %v", err)
	}
	snap, _ := mgr.ModelSnapshot("l1-victim")
	if snap.State == driver.StateSleepingL1 {
		t.Fatalf("l1-victim should have been demoted to L2/Unloaded")
	}
}

func TestEvictorWaitsForVictimVRAMReleaseBeforeSecondEviction(t *testing.T) {
	v1, _ := driver.NewMockDriver("victim-1", driver.MockOptions{VRAMRequiredMB: 8192})
	v2, _ := driver.NewMockDriver("victim-2", driver.MockOptions{VRAMRequiredMB: 8192})
	target, _ := driver.NewMockDriver("target", driver.MockOptions{VRAMRequiredMB: 12000})
	mgr := newEvictTestManager(t,
		manager.ModelOptions{Driver: v1, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: v2, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: target, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	var releaseAt time.Time
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		var used int64
		for _, s := range mgr.Snapshots() {
			if s.State != driver.StateActive {
				continue
			}
			used += s.VRAMRequiredMB
		}
		// Simulate slow CUDA release for victim-1: VRAM remains occupied for
		// 30ms after its FSM state has already changed to SleepingL1.
		vs, _ := mgr.ModelSnapshot("victim-1")
		if vs.State != driver.StateActive {
			if releaseAt.IsZero() {
				releaseAt = time.Now().Add(30 * time.Millisecond)
			}
			if time.Now().Before(releaseAt) {
				used += 8192
			}
		}
		free := int64(20470) - used
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 20470, VRAMUsedMB: used, VRAMFreeMB: free,
			MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{
		Collector:              collector,
		PollInterval:           5 * time.Millisecond,
		EvictionReleaseTimeout: 500 * time.Millisecond,
		Logger:                 slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	ctx := context.Background()
	for _, id := range []string{"victim-1", "victim-2"} {
		if _, err := mgr.Acquire(ctx, id, manager.PriorityAPI); err != nil {
			t.Fatal(err)
		}
		_ = mgr.Release(id)
		time.Sleep(5 * time.Millisecond)
	}
	mgr.SetAdmitter(evictor)
	if _, err := mgr.Acquire(ctx, "target", manager.PriorityInteractive); err != nil {
		t.Fatalf("acquire target: %v", err)
	}
	_ = mgr.Release("target")
	v2snap, _ := mgr.ModelSnapshot("victim-2")
	if v2snap.State != driver.StateActive {
		t.Fatalf("victim-2 was needlessly evicted (state=%s); evictor did not wait for victim-1 VRAM release", v2snap.State)
	}
}

func TestEvictorMinActiveDurationAntiThrash(t *testing.T) {
	victim, _ := driver.NewMockDriver("resident", driver.MockOptions{VRAMRequiredMB: 5000})
	target, _ := driver.NewMockDriver("challenger", driver.MockOptions{VRAMRequiredMB: 5000})
	mgr := newEvictTestManager(t,
		manager.ModelOptions{Driver: victim, IdleTTL: time.Minute, StartupTimeout: time.Second},
		manager.ModelOptions{Driver: target, IdleTTL: time.Minute, StartupTimeout: time.Second},
	)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		var used int64
		for _, s := range mgr.Snapshots() {
			if s.State == driver.StateActive {
				used += s.VRAMRequiredMB
			}
		}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 8192, VRAMUsedMB: used, VRAMFreeMB: 8192 - used,
			MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{
		Collector:         collector,
		PollInterval:      5 * time.Millisecond,
		MinActiveDuration: 200 * time.Millisecond,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "resident", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("resident")

	// Batch request must wait out the cooldown rather than evicting a freshly
	// woken model.
	shortCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err := evictor.Admit(shortCtx, AdmissionRequest{ModelID: "challenger", VRAMMB: 5000, Priority: manager.PriorityBatch})
	if err == nil {
		t.Fatal("batch admission succeeded during min_active_duration cooldown")
	}
	snap, _ := mgr.ModelSnapshot("resident")
	if snap.State != driver.StateActive {
		t.Fatalf("resident evicted during cooldown: %s", snap.State)
	}
	// Interactive request bypasses cooldown and evicts immediately.
	if _, err := evictor.Admit(ctx, AdmissionRequest{ModelID: "challenger", VRAMMB: 5000, Priority: manager.PriorityInteractive}); err != nil {
		t.Fatalf("interactive admission failed: %v", err)
	}
	snap, _ = mgr.ModelSnapshot("resident")
	if snap.State == driver.StateActive {
		t.Fatal("interactive request did not evict resident model")
	}
}

func TestEvictorPerGPULeaseReservation(t *testing.T) {
	m, _ := driver.NewMockDriver("gpu1-model", driver.MockOptions{VRAMRequiredMB: 4500})
	mgr := newEvictTestManager(t,
		manager.ModelOptions{Driver: m, IdleTTL: time.Minute, StartupTimeout: time.Second, NodeSelector: map[string]string{"gpu": "1"}},
	)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 20470, VRAMFreeMB: 20470}
		g1 := telemetry.GPUDevice{Index: 1, Vendor: "nvidia", VRAMTotalMB: 6144, VRAMFreeMB: 6144}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 26614, VRAMFreeMB: 26614,
			GPUs: []telemetry.GPUDevice{g0, g1}, MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	// Wire a per-GPU reservation callback (same shape as lease.Manager).
	reserved := map[string]int64{}
	evictor.SetLeaseReserveByGPU(func(gpu string) int64 { return reserved[gpu] })
	mgr.SetAdmitter(evictor)
	ctx := context.Background()
	// Reserve 18 GB on GPU 0 exclusively.
	reserved["0"] = 18000

	// GPU 1 admission must not be blocked by GPU 0's lease.
	if _, err := mgr.Acquire(ctx, "gpu1-model", manager.PriorityAPI); err != nil {
		t.Fatalf("gpu1 admission blocked by gpu0 lease: %v", err)
	}
	_ = mgr.Release("gpu1-model")
	// A new request on GPU 0 cannot fit without evicting (no models on GPU 0)
	// and must fail fast because the lease reserves the space.
	start := time.Now()
	_, err := evictor.Admit(ctx, AdmissionRequest{ModelID: "gpu0-model", GPU: "0", VRAMMB: 5000, Priority: manager.PriorityAPI})
	if !errors.Is(err, ErrInsufficientVRAM) {
		t.Fatalf("gpu0 admission error = %v, want ErrInsufficientVRAM", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("gpu0 blocked admission took %v; want fail-fast", elapsed)
	}
}

func findBlocker(blockers []Blocker, kind, id string) (Blocker, bool) {
	for _, b := range blockers {
		if b.Kind == kind && b.ID == id {
			return b, true
		}
	}
	return Blocker{}, false
}

func TestEvictorCapacityErrorHeldLeaseAndErrorsIs(t *testing.T) {
	mgr := newEvictTestManager(t)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 20470, VRAMFreeMB: 20470}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 20470, VRAMFreeMB: 20470,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	evictor.SetLeaseReserveByGPU(func(gpu string) int64 {
		if gpu == "0" {
			return 18000
		}
		return 0
	})
	evictor.SetLeaseBlockersByGPU(func(gpu string) []Blocker {
		if gpu == "0" {
			return []Blocker{{Kind: "lease", ID: "lse_held", Owner: "alice", VRAMMB: 18000, State: "held"}}
		}
		return nil
	})
	_, err := evictor.Admit(context.Background(), AdmissionRequest{ModelID: "new", GPU: "0", VRAMMB: 5000, Priority: manager.PriorityAPI})
	if !errors.Is(err, ErrInsufficientVRAM) {
		t.Fatalf("error = %v, want errors.Is ErrInsufficientVRAM", err)
	}
	var ce *CapacityError
	if !errors.As(err, &ce) {
		t.Fatalf("error = %T, want *CapacityError", err)
	}
	if ce.Kind != "vram" || ce.RequiredMB != 5000 || ce.FreeMB != 20470-18000 || len(ce.GPUs) != 1 || ce.GPUs[0] != "0" {
		t.Fatalf("CapacityError = %+v", ce)
	}
	b, ok := findBlocker(ce.Blockers, "lease", "lse_held")
	if !ok || b.Owner != "alice" || b.VRAMMB != 18000 || b.State != "held" {
		t.Fatalf("lease blocker = %+v, ok=%v (all=%+v)", b, ok, ce.Blockers)
	}
}

func TestEvictorCapacityErrorExternalResidual(t *testing.T) {
	mgr := newEvictTestManager(t)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 20470, VRAMUsedMB: 16000, VRAMFreeMB: 4470}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 20470, VRAMUsedMB: 16000, VRAMFreeMB: 4470,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	_, err := evictor.Admit(context.Background(), AdmissionRequest{ModelID: "too-big", GPU: "0", VRAMMB: 10000, Priority: manager.PriorityAPI})
	var ce *CapacityError
	if !errors.As(err, &ce) {
		t.Fatalf("error = %T (%v), want *CapacityError", err, err)
	}
	b, ok := findBlocker(ce.Blockers, "external", "external")
	if !ok || b.VRAMMB != 16000 || b.Owner != "" || b.State != "" {
		t.Fatalf("external blocker = %+v, ok=%v (all=%+v)", b, ok, ce.Blockers)
	}
}

func TestEvictorCapacityErrorPinnedAndSortedBlockers(t *testing.T) {
	pinned, err := driver.NewPinnedDriver(driver.PinnedOptions{
		ID: "whisper", Endpoint: "http://127.0.0.1:1", VRAMRequiredMB: 8000,
	})
	if err != nil {
		t.Fatal(err)
	}
	mgr := newEvictTestManager(t, manager.ModelOptions{Driver: pinned, IdleTTL: time.Minute, StartupTimeout: time.Second})
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 20470, VRAMUsedMB: 13000, VRAMFreeMB: 7470}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 20470, VRAMUsedMB: 13000, VRAMFreeMB: 7470,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	evictor.SetLeaseReserveByGPU(func(gpu string) int64 { return 1000 })
	evictor.SetLeaseBlockersByGPU(func(gpu string) []Blocker {
		return []Blocker{{Kind: "lease", ID: "lse_small", Owner: "bob", VRAMMB: 1000, State: "held"}}
	})
	_, err = evictor.Admit(context.Background(), AdmissionRequest{ModelID: "new", GPU: "0", VRAMMB: 9000, Priority: manager.PriorityAPI})
	var ce *CapacityError
	if !errors.As(err, &ce) {
		t.Fatalf("error = %T (%v), want *CapacityError", err, err)
	}
	if len(ce.Blockers) != 3 {
		t.Fatalf("blockers = %+v, want 3", ce.Blockers)
	}
	if ce.Blockers[0].Kind != "model" || ce.Blockers[0].ID != "whisper" || ce.Blockers[0].VRAMMB != 8000 || ce.Blockers[0].State != "Active" || ce.Blockers[0].Owner != "" {
		t.Fatalf("top blocker = %+v", ce.Blockers[0])
	}
	if ce.Blockers[1].Kind != "external" || ce.Blockers[1].VRAMMB != 4000 {
		t.Fatalf("second blocker = %+v", ce.Blockers[1])
	}
	if ce.Blockers[2].Kind != "lease" || ce.Blockers[2].ID != "lse_small" || ce.Blockers[2].VRAMMB != 1000 {
		t.Fatalf("third blocker = %+v", ce.Blockers[2])
	}
	for i := 1; i < len(ce.Blockers); i++ {
		if ce.Blockers[i-1].VRAMMB < ce.Blockers[i].VRAMMB {
			t.Fatalf("blockers not sorted desc: %+v", ce.Blockers)
		}
	}
}

func TestEvictorCapacityErrorMultiGPUDedup(t *testing.T) {
	mgr := newEvictTestManager(t)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 20470, VRAMFreeMB: 20470}
		g1 := telemetry.GPUDevice{Index: 1, Vendor: "nvidia", VRAMTotalMB: 20470, VRAMFreeMB: 20470}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 40940, VRAMFreeMB: 40940,
			GPUs: []telemetry.GPUDevice{g0, g1}, MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	hostWide := Blocker{Kind: "lease", ID: "lse_host", Owner: "host", VRAMMB: 20000, State: "held"}
	local := Blocker{Kind: "lease", ID: "lse_0", Owner: "job0", VRAMMB: 1000, State: "held"}
	evictor.SetLeaseBlockersByGPU(func(gpu string) []Blocker {
		out := []Blocker{hostWide}
		if gpu == "0" {
			out = append(out, local)
		}
		return out
	})
	evictor.SetLeaseReserveByGPU(func(gpu string) int64 {
		switch gpu {
		case "0":
			return 21000
		case "1":
			return 20000
		case "0,1":
			return 41000
		default:
			return 20000
		}
	})
	_, err := evictor.Admit(context.Background(), AdmissionRequest{ModelID: "new", GPU: "0,1", VRAMMB: 5000, Priority: manager.PriorityAPI})
	var ce *CapacityError
	if !errors.As(err, &ce) {
		t.Fatalf("error = %T (%v), want *CapacityError", err, err)
	}
	if len(ce.GPUs) != 2 || ce.GPUs[0] != "0" || ce.GPUs[1] != "1" {
		t.Fatalf("GPUs = %v, want [0 1]", ce.GPUs)
	}
	counts := map[string]int{}
	for _, b := range ce.Blockers {
		counts[b.Kind+":"+b.ID]++
	}
	if counts["lease:lse_host"] != 1 {
		t.Fatalf("host-wide lease count = %d, want 1 (all=%+v)", counts["lease:lse_host"], ce.Blockers)
	}
	if counts["lease:lse_0"] != 1 {
		t.Fatalf("local lease count = %d, want 1 (all=%+v)", counts["lease:lse_0"], ce.Blockers)
	}
	if len(ce.Blockers) != 2 {
		t.Fatalf("blockers = %+v, want 2", ce.Blockers)
	}
}

func TestEvictorCapacityErrorBarePathAndRAM(t *testing.T) {
	mgr := newEvictTestManager(t)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 4096, VRAMFreeMB: 4096}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 4096, VRAMFreeMB: 4096,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 65536, MemAvailableMB: 1024,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})

	// need > totalMB is a bare-sentinel fail-fast path.
	_, err := evictor.Admit(context.Background(), AdmissionRequest{ModelID: "impossible", GPU: "0", VRAMMB: 10000, Priority: manager.PriorityAPI})
	var ce *CapacityError
	if !errors.As(err, &ce) || ce.Kind != "vram" || ce.RequiredMB != 10000 || ce.FreeMB != 4096 {
		t.Fatalf("impossible fit error = %T %+v err=%v", err, ce, err)
	}
	if !errors.Is(err, ErrInsufficientVRAM) || errors.Is(err, ErrInsufficientRAM) {
		t.Fatalf("errors.Is compatibility wrong for %v", err)
	}

	// RAM fail-fast path.
	_, err = evictor.Admit(context.Background(), AdmissionRequest{ModelID: "ram", GPU: "0", VRAMMB: 1024, HostRAMMB: 4096, Priority: manager.PriorityAPI})
	ce = nil
	if !errors.As(err, &ce) || ce.Kind != "ram" || ce.RequiredMB != 4096 || ce.FreeMB != 1024 {
		t.Fatalf("RAM error = %T %+v err=%v", err, ce, err)
	}
	if !errors.Is(err, ErrInsufficientRAM) || errors.Is(err, ErrInsufficientVRAM) {
		t.Fatalf("errors.Is RAM compatibility wrong for %v", err)
	}
}

func TestEvictorResolveTargetsErrorStaysPlainSentinel(t *testing.T) {
	mgr := newEvictTestManager(t)
	collector := collectorFunc(func(ctx context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 4096, VRAMFreeMB: 4096}
		return telemetry.Snapshot{
			GPUVendor: "nvidia", GPUAvailable: true, VRAMTotalMB: 4096, VRAMFreeMB: 4096,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 65536, MemAvailableMB: 49152,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, PollInterval: 5 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	_, err := evictor.Admit(context.Background(), AdmissionRequest{ModelID: "new", GPU: "5", VRAMMB: 1024, Priority: manager.PriorityAPI})
	if !errors.Is(err, ErrInsufficientVRAM) {
		t.Fatalf("error = %v, want ErrInsufficientVRAM", err)
	}
	var ce *CapacityError
	if errors.As(err, &ce) {
		t.Fatalf("resolveTargets config error unexpectedly became CapacityError: %+v", ce)
	}
	if err == nil || !stringsContains(err.Error(), "GPU index 5 not found") {
		t.Fatalf("error = %v, want wrapped config detail", err)
	}
}

type freshCollectorFunc func(context.Context) (telemetry.Snapshot, error)

func (f freshCollectorFunc) Collect(context.Context) (telemetry.Snapshot, error) {
	return telemetry.Snapshot{}, errors.New("scheduler test: Collect called instead of CollectFresh")
}

func (f freshCollectorFunc) CollectFresh(ctx context.Context) (telemetry.Snapshot, error) {
	return f(ctx)
}

func TestEvictorAdmitIdleJobSuccessUsesCanonicalGPU(t *testing.T) {
	mgr := newEvictTestManager(t)
	probes := 0
	collector := freshCollectorFunc(func(context.Context) (telemetry.Snapshot, error) {
		probes++
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 1000, VRAMFreeMB: 1000}
		g1 := telemetry.GPUDevice{Index: 1, Vendor: "nvidia", VRAMTotalMB: 2000, VRAMUsedMB: 500, VRAMFreeMB: 1500}
		return telemetry.Snapshot{
			GPUAvailable: true, VRAMTotalMB: 3000, VRAMUsedMB: 500, VRAMFreeMB: 2500,
			GPUs: []telemetry.GPUDevice{g0, g1}, MemTotalMB: 0, MemAvailableMB: 0,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{
		Collector: collector, SafetyMarginMB: 128, RAMBufferMB: 1024,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	evictor.SetLeaseReserveByGPU(func(gpu string) int64 {
		if gpu == "1" {
			return 100
		}
		return 0
	})
	var callbackLabels []string
	label, err := evictor.AdmitIdleJob(context.Background(), AdmissionRequest{
		ModelID: "job", GPU: "1", VRAMMB: 512, HostRAMMB: 0,
		Priority: manager.PriorityInteractive, Warm: true,
		OnAdmitted: func(resolvedGPU string) error {
			callbackLabels = append(callbackLabels, resolvedGPU)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("AdmitIdleJob: %v", err)
	}
	if label != "1" {
		t.Fatalf("resolved label = %q, want 1", label)
	}
	if len(callbackLabels) != 1 || callbackLabels[0] != "1" {
		t.Fatalf("callback labels = %v, want exactly [1]", callbackLabels)
	}
	if probes != 2 {
		t.Fatalf("fresh telemetry probes = %d, want initial and in-queue reads", probes)
	}
}

func TestEvictorAdmitIdleJobPropagatesCallbackError(t *testing.T) {
	mgr := newEvictTestManager(t)
	collector := collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 1000, VRAMFreeMB: 1000}
		return telemetry.Snapshot{
			GPUAvailable: true, VRAMTotalMB: 1000, VRAMFreeMB: 1000,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 1000, MemAvailableMB: 1000,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector})
	callbackErr := errors.New("idle job callback failed")
	callbackCalls := 0
	_, err := evictor.AdmitIdleJob(context.Background(), AdmissionRequest{
		ModelID: "job", GPU: "0", VRAMMB: 100,
		OnAdmitted: func(string) error {
			callbackCalls++
			return callbackErr
		},
	})
	if err != callbackErr {
		t.Fatalf("error = %v, want exact callback error %v", err, callbackErr)
	}
	if callbackCalls != 1 {
		t.Fatalf("callback calls = %d, want 1", callbackCalls)
	}
}

func TestEvictorAdmitIdleJobRejectsInvalidRequestBeforeProbing(t *testing.T) {
	tests := []struct {
		name        string
		req         AdmissionRequest
		nilCallback bool
	}{
		{name: "zero VRAM", req: AdmissionRequest{GPU: "0", VRAMMB: 0}},
		{name: "negative VRAM", req: AdmissionRequest{GPU: "0", VRAMMB: -1}},
		{name: "negative host RAM", req: AdmissionRequest{GPU: "0", VRAMMB: 1, HostRAMMB: -1}},
		{name: "empty GPU", req: AdmissionRequest{VRAMMB: 1}},
		{name: "auto GPU", req: AdmissionRequest{GPU: "auto", VRAMMB: 1}},
		{name: "leading zero", req: AdmissionRequest{GPU: "00", VRAMMB: 1}},
		{name: "plus sign", req: AdmissionRequest{GPU: "+0", VRAMMB: 1}},
		{name: "negative index", req: AdmissionRequest{GPU: "-1", VRAMMB: 1}},
		{name: "whitespace", req: AdmissionRequest{GPU: " 0", VRAMMB: 1}},
		{name: "multiple GPUs", req: AdmissionRequest{GPU: "0,1", VRAMMB: 1}},
		{name: "nil callback", req: AdmissionRequest{GPU: "0", VRAMMB: 1}, nilCallback: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newEvictTestManager(t)
			probes := 0
			callbacks := 0
			collector := collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
				probes++
				g0 := telemetry.GPUDevice{Index: 0, VRAMTotalMB: 1000, VRAMFreeMB: 1000}
				return telemetry.Snapshot{GPUAvailable: true, VRAMTotalMB: 1000, VRAMFreeMB: 1000,
					GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 1000, MemAvailableMB: 1000}, nil
			})
			evictor := NewEvictor(mgr, EvictorOptions{Collector: collector})
			req := tc.req
			if !tc.nilCallback {
				req.OnAdmitted = func(string) error {
					callbacks++
					return nil
				}
			}
			_, err := evictor.AdmitIdleJob(context.Background(), req)
			if err == nil {
				t.Fatal("invalid idle-job request succeeded")
			}
			if !stringsContains(err.Error(), "scheduler:") {
				t.Fatalf("error = %v, want descriptive scheduler error", err)
			}
			if tc.req.GPU != "" && stringsContains(err.Error(), tc.req.GPU) {
				t.Fatalf("error echoes rejected GPU selector %q: %v", tc.req.GPU, err)
			}
			if probes != 0 || callbacks != 0 {
				t.Fatalf("probes = %d, callbacks = %d; invalid request must not probe or callback", probes, callbacks)
			}
		})
	}
}

func TestEvictorAdmitIdleJobRejectsMarginOverflowBeforeProbing(t *testing.T) {
	tests := []struct {
		name           string
		req            AdmissionRequest
		safetyMarginMB int64
		ramBufferMB    int64
	}{
		{
			name:           "VRAM request overflow",
			req:            AdmissionRequest{GPU: "0", VRAMMB: math.MaxInt64},
			safetyMarginMB: 1,
		},
		{
			name:           "VRAM margin overflow",
			req:            AdmissionRequest{GPU: "0", VRAMMB: 1},
			safetyMarginMB: math.MaxInt64,
		},
		{
			name:        "RAM request overflow",
			req:         AdmissionRequest{GPU: "0", VRAMMB: 1, HostRAMMB: math.MaxInt64},
			ramBufferMB: 1,
		},
		{
			name:        "RAM buffer overflow",
			req:         AdmissionRequest{GPU: "0", VRAMMB: 1, HostRAMMB: 1},
			ramBufferMB: math.MaxInt64,
		},
		{
			name:           "negative VRAM margin",
			req:            AdmissionRequest{GPU: "0", VRAMMB: 1},
			safetyMarginMB: -1,
		},
		{
			name:        "negative RAM margin",
			req:         AdmissionRequest{GPU: "0", VRAMMB: 1, HostRAMMB: 1},
			ramBufferMB: -1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newEvictTestManager(t)
			probes := 0
			callbacks := 0
			collector := collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
				probes++
				g0 := telemetry.GPUDevice{Index: 0, VRAMTotalMB: 1000, VRAMFreeMB: 1000}
				return telemetry.Snapshot{GPUAvailable: true, VRAMTotalMB: 1000, VRAMFreeMB: 1000,
					GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 1000, MemAvailableMB: 1000}, nil
			})
			evictor := NewEvictor(mgr, EvictorOptions{
				Collector: collector, SafetyMarginMB: tc.safetyMarginMB, RAMBufferMB: tc.ramBufferMB,
			})
			req := tc.req
			req.OnAdmitted = func(string) error {
				callbacks++
				return nil
			}
			_, err := evictor.AdmitIdleJob(context.Background(), req)
			if err == nil {
				t.Fatal("invalid idle-job margin succeeded")
			}
			if !stringsContains(err.Error(), "scheduler:") {
				t.Fatalf("error = %v, want descriptive scheduler error", err)
			}
			if probes != 0 || callbacks != 0 {
				t.Fatalf("probes = %d, callbacks = %d; invalid margin must not probe or callback", probes, callbacks)
			}
		})
	}
}

func TestEvictorAdmitIdleJobTelemetryFailsClosed(t *testing.T) {
	validGPU := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 1000, VRAMFreeMB: 1000}
	tests := []struct {
		name      string
		collector telemetry.Collector
		gpu       string
	}{
		{name: "nil collector", collector: nil, gpu: "0"},
		{name: "collect error", collector: collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
			return telemetry.Snapshot{}, errors.New("telemetry failed")
		}), gpu: "0"},
		{name: "GPU unavailable", collector: collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
			return telemetry.Snapshot{GPUAvailable: false, VRAMTotalMB: 1000, VRAMFreeMB: 1000,
				GPUs: []telemetry.GPUDevice{validGPU}, MemTotalMB: 1000, MemAvailableMB: 1000}, nil
		}), gpu: "0"},
		{name: "aggregate total unavailable", collector: collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
			return telemetry.Snapshot{GPUAvailable: true, VRAMTotalMB: 0, GPUs: []telemetry.GPUDevice{validGPU},
				MemTotalMB: 1000, MemAvailableMB: 1000}, nil
		}), gpu: "0"},
		{name: "aggregate only", collector: collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
			return telemetry.Snapshot{GPUAvailable: true, VRAMTotalMB: 1000, VRAMFreeMB: 1000,
				MemTotalMB: 1000, MemAvailableMB: 1000}, nil
		}), gpu: "0"},
		{name: "selected device missing", collector: collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
			return telemetry.Snapshot{GPUAvailable: true, VRAMTotalMB: 1000, VRAMFreeMB: 1000,
				GPUs: []telemetry.GPUDevice{validGPU}, MemTotalMB: 1000, MemAvailableMB: 1000}, nil
		}), gpu: "1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newEvictTestManager(t)
			evictor := NewEvictor(mgr, EvictorOptions{Collector: tc.collector, RequireTelemetry: false})
			callbacks := 0
			_, err := evictor.AdmitIdleJob(context.Background(), AdmissionRequest{
				ModelID: "job", GPU: tc.gpu, VRAMMB: 1,
				OnAdmitted: func(string) error {
					callbacks++
					return nil
				},
			})
			if err == nil {
				t.Fatal("idle-job request succeeded without usable telemetry")
			}
			if callbacks != 0 {
				t.Fatalf("callback calls = %d, want 0", callbacks)
			}
		})
	}
}

func TestEvictorAdmitIdleJobRechecksTelemetry(t *testing.T) {
	mgr := newEvictTestManager(t)
	probes := 0
	collector := collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
		probes++
		if probes > 1 {
			return telemetry.Snapshot{}, errors.New("second telemetry probe failed")
		}
		g0 := telemetry.GPUDevice{Index: 0, VRAMTotalMB: 1000, VRAMFreeMB: 1000}
		return telemetry.Snapshot{GPUAvailable: true, VRAMTotalMB: 1000, VRAMFreeMB: 1000,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 1000, MemAvailableMB: 1000}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector})
	callbacks := 0
	_, err := evictor.AdmitIdleJob(context.Background(), AdmissionRequest{
		ModelID: "job", GPU: "0", VRAMMB: 1,
		OnAdmitted: func(string) error {
			callbacks++
			return nil
		},
	})
	if err == nil || !stringsContains(err.Error(), "second telemetry probe failed") {
		t.Fatalf("error = %v, want second telemetry failure", err)
	}
	if probes != 2 || callbacks != 0 {
		t.Fatalf("probes = %d, callbacks = %d; want 2 and 0", probes, callbacks)
	}
}

func TestEvictorAdmitIdleJobDoesNotEvictIdleModel(t *testing.T) {
	victim, err := driver.NewMockDriver("idle-victim", driver.MockOptions{VRAMRequiredMB: 800})
	if err != nil {
		t.Fatal(err)
	}
	mgr := newEvictTestManager(t, manager.ModelOptions{
		Driver: victim, IdleTTL: time.Minute, StartupTimeout: time.Second,
		NodeSelector: map[string]string{"gpu": "0"},
	})
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "idle-victim", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("idle-victim")
	collector := collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
		var used int64
		for _, snapshot := range mgr.Snapshots() {
			if snapshot.State == driver.StateActive {
				used += snapshot.VRAMRequiredMB
			}
		}
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 1000, VRAMUsedMB: used, VRAMFreeMB: 1000 - used}
		return telemetry.Snapshot{
			GPUAvailable: true, VRAMTotalMB: 1000, VRAMUsedMB: used, VRAMFreeMB: 1000 - used,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 65536, MemAvailableMB: 65536,
		}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, SafetyMarginMB: 100})
	evictor.SetLeaseReserveByGPU(func(gpu string) int64 {
		if gpu == "0" {
			return 100
		}
		return 0
	})
	callbacks := 0
	_, err = evictor.AdmitIdleJob(ctx, AdmissionRequest{
		ModelID: "job", GPU: "0", VRAMMB: 500,
		OnAdmitted: func(string) error {
			callbacks++
			return nil
		},
	})
	var capacityErr *CapacityError
	if !errors.As(err, &capacityErr) {
		t.Fatalf("error = %T %v, want *CapacityError", err, err)
	}
	if capacityErr.Kind != "vram" || capacityErr.RequiredMB != 600 || capacityErr.FreeMB != 100 {
		t.Fatalf("capacity error = %+v, want VRAM required 600 and free 100", capacityErr)
	}
	if callbacks != 0 {
		t.Fatalf("callback calls = %d, want 0", callbacks)
	}
	snapshot, _ := mgr.ModelSnapshot("idle-victim")
	if snapshot.State != driver.StateActive {
		t.Fatalf("idle model state = %s, want unchanged Active", snapshot.State)
	}
}

func TestEvictorAdmitIdleJobDoesNotDemoteL1ForRAM(t *testing.T) {
	victim, err := driver.NewMockDriver("l1-victim", driver.MockOptions{
		VRAMRequiredMB: 100, HostRAMRequiredMB: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	mgr := newEvictTestManager(t, manager.ModelOptions{
		Driver: victim, IdleTTL: time.Minute, StartupTimeout: time.Second,
	})
	ctx := context.Background()
	if _, err := mgr.Acquire(ctx, "l1-victim", manager.PriorityAPI); err != nil {
		t.Fatal(err)
	}
	_ = mgr.Release("l1-victim")
	memAvailable := int64(65536)
	collector := collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, Vendor: "nvidia", VRAMTotalMB: 1000, VRAMFreeMB: 1000}
		return telemetry.Snapshot{
			GPUAvailable: true, VRAMTotalMB: 1000, VRAMFreeMB: 1000,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 65536, MemAvailableMB: memAvailable,
		}, nil
	})
	if err := mgr.Evict(ctx, "l1-victim", driver.StateSleepingL1); err != nil {
		t.Fatal(err)
	}
	memAvailable = 1024
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, RAMBufferMB: 1024})
	callbacks := 0
	_, err = evictor.AdmitIdleJob(ctx, AdmissionRequest{
		ModelID: "job", GPU: "0", VRAMMB: 100, HostRAMMB: 4096,
		OnAdmitted: func(string) error {
			callbacks++
			return nil
		},
	})
	var capacityErr *CapacityError
	if !errors.As(err, &capacityErr) {
		t.Fatalf("error = %T %v, want *CapacityError", err, err)
	}
	if capacityErr.Kind != "ram" || capacityErr.RequiredMB != 5120 || capacityErr.FreeMB != 1024 {
		t.Fatalf("capacity error = %+v, want RAM required 5120 and free 1024", capacityErr)
	}
	if callbacks != 0 {
		t.Fatalf("callback calls = %d, want 0", callbacks)
	}
	snapshot, _ := mgr.ModelSnapshot("l1-victim")
	if snapshot.State != driver.StateSleepingL1 {
		t.Fatalf("L1 model state = %s, want unchanged SleepingL1", snapshot.State)
	}
}

func TestEvictorAdmitIdleJobUnknownRequiredRAMFailsClosed(t *testing.T) {
	mgr := newEvictTestManager(t)
	collector := collectorFunc(func(context.Context) (telemetry.Snapshot, error) {
		g0 := telemetry.GPUDevice{Index: 0, VRAMTotalMB: 1000, VRAMFreeMB: 1000}
		return telemetry.Snapshot{GPUAvailable: true, VRAMTotalMB: 1000, VRAMFreeMB: 1000,
			GPUs: []telemetry.GPUDevice{g0}, MemTotalMB: 0, MemAvailableMB: 0}, nil
	})
	evictor := NewEvictor(mgr, EvictorOptions{Collector: collector, RAMBufferMB: 1024})
	callbacks := 0
	_, err := evictor.AdmitIdleJob(context.Background(), AdmissionRequest{
		ModelID: "job", GPU: "0", VRAMMB: 100, HostRAMMB: 1,
		OnAdmitted: func(string) error {
			callbacks++
			return nil
		},
	})
	if err == nil || !stringsContains(err.Error(), "host RAM telemetry unavailable") {
		t.Fatalf("error = %v, want unknown host RAM failure", err)
	}
	if callbacks != 0 {
		t.Fatalf("callback calls = %d, want 0", callbacks)
	}
}

func stringsContains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
