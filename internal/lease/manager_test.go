package lease

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type recordingCapacity struct {
	mu      sync.Mutex
	calls   []int64
	failErr error
	block   chan struct{}
}

func (c *recordingCapacity) EnsureFree(ctx context.Context, vramMB int64, exclude string) error {
	c.mu.Lock()
	c.calls = append(c.calls, vramMB)
	failErr := c.failErr
	c.mu.Unlock()
	if c.block != nil {
		select {
		case <-c.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return failErr
}

func TestLeaseCreateRenewDeleteAndReserve(t *testing.T) {
	cap := &recordingCapacity{}
	m := NewManager(cap, 5*time.Minute, time.Hour)
	ctx := context.Background()
	created, err := m.Create(ctx, Request{
		VRAMMB:       18000,
		Holder:       "qlora",
		Priority:     "batch",
		TTL:          Duration(10 * time.Minute),
		NodeSelector: map[string]string{"gpu.vendor": "nvidia"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.VRAMMB != 18000 || created.Priority != "batch" || created.TTLSeconds != 600 {
		t.Fatalf("lease = %+v", created)
	}
	if len(cap.calls) != 1 || cap.calls[0] != 18000 {
		t.Fatalf("capacity calls = %v", cap.calls)
	}
	if got := m.ReservedVRAMMB(); got != 18000 {
		t.Fatalf("reserved = %d", got)
	}
	if got := m.Count(); got != 1 {
		t.Fatalf("count = %d", got)
	}

	// Renew extends expiration.
	before := created.ExpiresAt
	time.Sleep(5 * time.Millisecond)
	renewed, err := m.Renew(created.ID, 20*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !renewed.ExpiresAt.After(before) || renewed.TTLSeconds != 1200 {
		t.Fatalf("renewed = %+v (before %s)", renewed, before)
	}
	if _, err := m.Renew("missing", 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("renew missing error = %v", err)
	}

	released, err := m.Delete(created.ID)
	if err != nil || released.ID != created.ID {
		t.Fatalf("delete = %+v, %v", released, err)
	}
	if m.ReservedVRAMMB() != 0 || m.Count() != 0 {
		t.Fatalf("lease not removed")
	}
	if _, err := m.Delete(created.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("double delete error = %v", err)
	}
}

func TestLeaseValidationAndAdmissionFailure(t *testing.T) {
	cap := &recordingCapacity{failErr: errors.New("no vram")}
	m := NewManager(cap, time.Minute, time.Hour)
	if _, err := m.Create(context.Background(), Request{VRAMMB: 0}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("zero vram error = %v", err)
	}
	if _, err := m.Create(context.Background(), Request{VRAMMB: 100, Priority: "urgent"}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("bad priority error = %v", err)
	}
	if _, err := m.Create(context.Background(), Request{VRAMMB: 100, TTL: Duration(2 * time.Hour)}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("too long ttl error = %v", err)
	}
	if _, err := m.Create(context.Background(), Request{VRAMMB: 100}); err == nil || !errors.Is(err, cap.failErr) {
		t.Fatalf("admission failure not propagated: %v", err)
	}
	if m.Count() != 0 {
		t.Fatal("failed admission must not record lease")
	}
}

func TestLeaseExpiry(t *testing.T) {
	m := NewManager(nil, 5*time.Minute, time.Hour)
	created, err := m.Create(context.Background(), Request{VRAMMB: 1000, TTL: Duration(2 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	if expired := m.Expire(created.ExpiresAt.Add(-time.Second)); len(expired) != 0 {
		t.Fatalf("expired early: %+v", expired)
	}
	expired := m.Expire(created.ExpiresAt.Add(time.Millisecond))
	if len(expired) != 1 || expired[0].ID != created.ID {
		t.Fatalf("expired = %+v", expired)
	}
	if m.Count() != 0 || m.ReservedVRAMMB() != 0 {
		t.Fatal("expired lease still reserved")
	}
	if _, ok := m.Get(created.ID); ok {
		t.Fatal("expired lease still gettable")
	}
}

func TestLeaseSweeperAutoExpires(t *testing.T) {
	m := NewManager(nil, time.Minute, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	expiredCh := make(chan Lease, 1)
	go m.RunSweeper(ctx, 10*time.Millisecond, func(l Lease) { expiredCh <- l })
	created, err := m.Create(context.Background(), Request{VRAMMB: 512, TTL: Duration(30 * time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case l := <-expiredCh:
		if l.ID != created.ID {
			t.Fatalf("wrong lease expired: %s", l.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lease did not auto-expire")
	}
	if m.Count() != 0 {
		t.Fatal("count not zero after expiry")
	}
}

func TestLeaseDurationJSON(t *testing.T) {
	var d Duration
	if err := d.UnmarshalJSON([]byte(`"5m"`)); err != nil || d.Duration() != 5*time.Minute {
		t.Fatalf("string duration: %v %v", d, err)
	}
	if err := d.UnmarshalJSON([]byte(`30`)); err != nil || d.Duration() != 30*time.Second {
		t.Fatalf("numeric duration: %v %v", d, err)
	}
	if err := d.UnmarshalJSON([]byte(`"nope"`)); err == nil {
		t.Fatal("expected invalid duration error")
	}
}

type gpuRecordingCapacity struct {
	recordingCapacity
	lastGPU string
	lastRes string
}

func (c *gpuRecordingCapacity) EnsureFreeForGPU(ctx context.Context, gpu string, vramMB, hostRAMMB int64, priority string, exclude string) (string, error) {
	c.lastGPU = gpu
	if err := c.EnsureFree(ctx, vramMB, exclude); err != nil {
		return "", err
	}
	if gpu == "" {
		c.lastRes = "1"
		return "1", nil
	}
	c.lastRes = gpu
	return gpu, nil
}

func TestLeasePerGPUReservationAndResolution(t *testing.T) {
	cap := &gpuRecordingCapacity{}
	m := NewManager(cap, 5*time.Minute, time.Hour)
	ctx := context.Background()
	l0, err := m.Create(ctx, Request{VRAMMB: 18000, GPU: "0", Holder: "job0"})
	if err != nil {
		t.Fatal(err)
	}
	if l0.GPU != "0" {
		t.Fatalf("resolved GPU = %q, want 0", l0.GPU)
	}
	l1, err := m.Create(ctx, Request{VRAMMB: 4000, GPU: "", Holder: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	if l1.GPU != "1" {
		t.Fatalf("auto resolved GPU = %q, want 1", l1.GPU)
	}
	if got := m.ReservedVRAMMBForGPU("0"); got != 18000 {
		t.Fatalf("reserved GPU0 = %d, want 18000", got)
	}
	if got := m.ReservedVRAMMBForGPU("1"); got != 4000 {
		t.Fatalf("reserved GPU1 = %d, want 4000", got)
	}
	if got := m.ReservedVRAMMBForGPU("__all__"); got != 22000 {
		t.Fatalf("reserved all = %d, want 22000", got)
	}
	if got := m.ReservedVRAMMBForGPU("0,1"); got != 22000 {
		t.Fatalf("reserved 0,1 = %d, want 22000", got)
	}
	byGPU := m.ReservedVRAMByGPU()
	if byGPU["0"] != 18000 || byGPU["1"] != 4000 {
		t.Fatalf("byGPU = %+v", byGPU)
	}

	// Host-wide lease (legacy recordingCapacity path) counts on every GPU.
	m2 := NewManager(&recordingCapacity{}, time.Minute, time.Hour)
	if _, err := m2.Create(ctx, Request{VRAMMB: 1000, GPU: ""}); err != nil {
		t.Fatal(err)
	}
	if got := m2.ReservedVRAMMBForGPU("0"); got != 1000 {
		// recordingCapacity has no GPUCapacity extension, so req GPU stays ""
		// which is host-wide and must be counted on GPU 0.
		t.Fatalf("host-wide reservation on GPU0 = %d, want 1000", got)
	}
}

func TestLeaseActiveByGPUResolutionAndExpiry(t *testing.T) {
	cap := &gpuRecordingCapacity{}
	m := NewManager(cap, 5*time.Minute, time.Hour)
	ctx := context.Background()
	l0, err := m.Create(ctx, Request{VRAMMB: 18000, GPU: "0", Holder: "job0"})
	if err != nil {
		t.Fatal(err)
	}
	l01, err := m.Create(ctx, Request{VRAMMB: 6000, GPU: "0,1", Holder: "multi"})
	if err != nil {
		t.Fatal(err)
	}
	// A comma label resolves against either member GPU.
	g0 := m.ActiveByGPU("0")
	if len(g0) != 2 || g0[0].ID != l0.ID || g0[1].ID != l01.ID {
		t.Fatalf("ActiveByGPU(0) = %+v, want both leases", g0)
	}
	g1 := m.ActiveByGPU("1")
	if len(g1) != 1 || g1[0].ID != l01.ID {
		t.Fatalf("ActiveByGPU(1) = %+v, want only 0,1 lease", g1)
	}
	if got := m.ActiveByGPU("2"); len(got) != 0 {
		t.Fatalf("ActiveByGPU(2) = %+v, want empty", got)
	}
	for _, label := range []string{"", "all", "__all__", "0,1"} {
		if got := m.ActiveByGPU(label); len(got) != 2 {
			t.Fatalf("ActiveByGPU(%q) = %+v, want all leases", label, got)
		}
	}

	// Host-wide lease (legacy recordingCapacity path) matches every GPU.
	m2 := NewManager(&recordingCapacity{}, time.Minute, time.Hour)
	host, err := m2.Create(ctx, Request{VRAMMB: 1000, GPU: "", Holder: "host"})
	if err != nil {
		t.Fatal(err)
	}
	gpu1, err := m2.Create(ctx, Request{VRAMMB: 2000, GPU: "1", Holder: "gpu1"})
	if err != nil {
		t.Fatal(err)
	}
	if got := m2.ActiveByGPU("0"); len(got) != 1 || got[0].ID != host.ID {
		t.Fatalf("ActiveByGPU(0) = %+v, want host-wide lease", got)
	}
	if got := m2.ActiveByGPU("1"); len(got) != 2 {
		t.Fatalf("ActiveByGPU(1) = %+v, want host-wide + gpu1", got)
	}
	if got := m2.ActiveByGPU("0,1"); len(got) != 2 {
		t.Fatalf("ActiveByGPU(0,1) = %+v, want both", got)
	}

	// Expired leases are purged by ActiveByGPU just like ReservedVRAMMBForGPU.
	if _, err := m2.Renew(host.ID, time.Hour); err != nil {
		t.Fatal(err)
	}
	m2.Expire(gpu1.ExpiresAt.Add(time.Millisecond))
	if got := m2.ActiveByGPU("1"); len(got) != 1 || got[0].ID != host.ID {
		t.Fatalf("ActiveByGPU(1) after expiry = %+v, want host-wide only", got)
	}
}
