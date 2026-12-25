package telemetry

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseMeminfoUsesMemAvailableNotMemFree(t *testing.T) {
	data := []byte("MemTotal:       16000000 kB\nMemFree:         1000000 kB\nMemAvailable:    9000000 kB\n")
	info, err := ParseMeminfo(data)
	if err != nil {
		t.Fatal(err)
	}
	if info.TotalMB != 15625 {
		t.Errorf("total = %d", info.TotalMB)
	}
	if info.AvailableMB != 8789 {
		t.Errorf("available = %d, want 8789 (MemAvailable, not MemFree)", info.AvailableMB)
	}
	if _, err := ParseMeminfo([]byte("MemTotal: 100 kB\nMemFree: 90 kB\n")); err == nil {
		t.Fatal("expected missing MemAvailable error")
	}
}

func TestParseNvidiaSMILegacy3Column(t *testing.T) {
	snap, err := ParseNvidiaSMI([]byte("24576, 1024, 23552\n24576, 2048, 22528\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !snap.GPUAvailable || snap.GPUVendor != "nvidia" {
		t.Fatalf("snap = %+v", snap)
	}
	if snap.VRAMTotalMB != 49152 || snap.VRAMUsedMB != 3072 || snap.VRAMFreeMB != 46080 {
		t.Fatalf("sums wrong: %+v", snap)
	}
	if len(snap.GPUs) != 2 {
		t.Fatalf("gpus = %+v", snap.GPUs)
	}
	if snap.GPUs[0].Index != 0 || snap.GPUs[1].Index != 1 {
		t.Fatalf("legacy indices = %+v", snap.GPUs)
	}
	if _, err := ParseNvidiaSMI([]byte("bad,row\n")); err == nil {
		t.Fatal("expected parse error")
	}
}

func TestParseNvidiaSMIHeterogeneous6Column(t *testing.T) {
	raw := "0, GPU-d8d28ea3-5072-a697-6165-5f058767e967, NVIDIA RTX A4500, 20470, 3079, 17391\n" +
		"1, GPU-11111111-2222-3333-4444-555555555555, NVIDIA GeForce GTX 1660 SUPER, 6144, 383, 5761\n"
	snap, err := ParseNvidiaSMI([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if snap.GPUVendor != "nvidia" || !snap.GPUAvailable {
		t.Fatalf("snap = %+v", snap)
	}
	if snap.VRAMTotalMB != 26614 || snap.VRAMUsedMB != 3462 || snap.VRAMFreeMB != 23152 {
		t.Fatalf("aggregate wrong: %+v", snap)
	}
	if len(snap.GPUs) != 2 {
		t.Fatalf("len(GPUs) = %d, want 2", len(snap.GPUs))
	}
	g0, g1 := snap.GPUs[0], snap.GPUs[1]
	if g0.Index != 0 || g0.UUID != "GPU-d8d28ea3-5072-a697-6165-5f058767e967" || g0.Name != "NVIDIA RTX A4500" || g0.VRAMTotalMB != 20470 || g0.VRAMUsedMB != 3079 || g0.VRAMFreeMB != 17391 {
		t.Fatalf("gpu0 = %+v", g0)
	}
	if g1.Index != 1 || g1.Name != "NVIDIA GeForce GTX 1660 SUPER" || g1.VRAMTotalMB != 6144 || g1.VRAMUsedMB != 383 || g1.VRAMFreeMB != 5761 {
		t.Fatalf("gpu1 = %+v", g1)
	}
}

func TestReadAMDSysfs(t *testing.T) {
	root := t.TempDir()
	dev := filepath.Join(root, "card0", "device")
	if err := os.MkdirAll(dev, 0o755); err != nil {
		t.Fatal(err)
	}
	// 16 GiB total, 4 GiB used (bytes).
	if err := os.WriteFile(filepath.Join(dev, "mem_info_vram_total"), []byte("17179869184\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dev, "mem_info_vram_used"), []byte("4294967296\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Connector entry that must be ignored.
	if err := os.MkdirAll(filepath.Join(root, "card0-DP-1", "device"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "card0-DP-1", "device", "mem_info_vram_total"), []byte("999495424\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	snap, found, err := ReadAMDSysfs(root)
	if err != nil || !found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	if snap.GPUVendor != "amd" || snap.VRAMTotalMB != 16384 || snap.VRAMUsedMB != 4096 || snap.VRAMFreeMB != 12288 {
		t.Fatalf("snap = %+v", snap)
	}
	if len(snap.GPUs) != 1 || snap.GPUs[0].Index != 0 || snap.GPUs[0].VRAMTotalMB != 16384 {
		t.Fatalf("gpus = %+v", snap.GPUs)
	}
}

func TestReadAMDSysfsMultipleSorted(t *testing.T) {
	root := t.TempDir()
	for _, card := range []string{"card2", "card0"} {
		dev := filepath.Join(root, card, "device")
		if err := os.MkdirAll(dev, 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(dev, "mem_info_vram_total"), []byte("8589934592\n"), 0o644)
		_ = os.WriteFile(filepath.Join(dev, "mem_info_vram_used"), []byte("1073741824\n"), 0o644)
	}
	snap, found, err := ReadAMDSysfs(root)
	if err != nil || !found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	if len(snap.GPUs) != 2 || snap.GPUs[0].Index != 0 || snap.GPUs[1].Index != 2 {
		t.Fatalf("gpus not sorted by card index: %+v", snap.GPUs)
	}
	if snap.VRAMTotalMB != 16384 {
		t.Fatalf("total = %d", snap.VRAMTotalMB)
	}
}

func TestParseAMDSMIJSON(t *testing.T) {
	data := []byte(`[{"gpu":0,"mem_usage":{"total":"17179869184","used":"4294967296"}}]`)
	snap, err := ParseAMDSMIJSON(data)
	if err != nil {
		t.Fatal(err)
	}
	if snap.VRAMTotalMB != 16384 || snap.VRAMUsedMB != 4096 || snap.VRAMFreeMB != 12288 {
		t.Fatalf("snap = %+v", snap)
	}
	if len(snap.GPUs) != 1 || snap.GPUs[0].VRAMTotalMB != 16384 {
		t.Fatalf("gpus = %+v", snap.GPUs)
	}
}

func TestParseAMDSMIJSONUnits(t *testing.T) {
	cases := []struct {
		total string
		want  int64
	}{
		{`"16.5 GiB"`, 16896},
		{`"16368 MiB"`, 16368},
		{`"17179869184 B"`, 16384},
		{`"17179869184"`, 16384},
		{`16384`, 16384},
	}
	for _, tc := range cases {
		data := []byte(`[{"gpu":0,"mem_usage":{"total":` + tc.total + `,"used":"1 MiB"}}]`)
		snap, err := ParseAMDSMIJSON(data)
		if err != nil {
			t.Fatalf("total=%s: %v", tc.total, err)
		}
		if snap.VRAMTotalMB != tc.want {
			t.Errorf("total=%s -> %d, want %d", tc.total, snap.VRAMTotalMB, tc.want)
		}
	}
}

func TestAutoCollector(t *testing.T) {
	memPath := filepath.Join(t.TempDir(), "meminfo")
	if err := os.WriteFile(memPath, []byte("MemTotal: 8000000 kB\nMemAvailable: 4000000 kB\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	c := NewCollector(Options{
		GPU:         "auto",
		MeminfoPath: memPath,
		CacheTTL:    -1,
		Runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
			return []byte("24576, 4096, 20480\n"), nil
		},
	})
	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !snap.GPUAvailable || snap.GPUVendor != "nvidia" || snap.VRAMFreeMB != 20480 {
		t.Fatalf("snap = %+v", snap)
	}
	if snap.MemAvailableMB != 3906 {
		t.Fatalf("memavailable = %d", snap.MemAvailableMB)
	}

	cpu := NewCollector(Options{GPU: "none", MeminfoPath: memPath, CacheTTL: -1})
	snap, err = cpu.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if snap.GPUAvailable || snap.GPUVendor != "cpu" {
		t.Fatalf("cpu snap = %+v", snap)
	}
}

func TestAutoCollectorMixedVendor(t *testing.T) {
	memPath := filepath.Join(t.TempDir(), "meminfo")
	_ = os.WriteFile(memPath, []byte("MemTotal: 8000000 kB\nMemAvailable: 4000000 kB\n"), 0o644)
	amdRoot := t.TempDir()
	dev := filepath.Join(amdRoot, "card0", "device")
	_ = os.MkdirAll(dev, 0o755)
	_ = os.WriteFile(filepath.Join(dev, "mem_info_vram_total"), []byte("17179869184\n"), 0o644)
	_ = os.WriteFile(filepath.Join(dev, "mem_info_vram_used"), []byte("4294967296\n"), 0o644)

	c := NewCollector(Options{
		GPU:             "auto",
		AMDGPUSysfsRoot: amdRoot,
		MeminfoPath:     memPath,
		CacheTTL:        -1,
		Runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
			if name == "amd-smi" {
				return nil, os.ErrNotExist
			}
			return []byte("0, GPU-a, NVIDIA RTX A4500, 20470, 1000, 19470\n"), nil
		},
	})
	snap, err := c.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if snap.GPUVendor != "mixed" || !snap.GPUAvailable {
		t.Fatalf("snap = %+v", snap)
	}
	if len(snap.GPUs) != 2 {
		t.Fatalf("gpus = %+v", snap.GPUs)
	}
	if snap.VRAMTotalMB != 20470+16384 {
		t.Fatalf("total = %d", snap.VRAMTotalMB)
	}
	if snap.GPUs[0].Vendor != "nvidia" || snap.GPUs[1].Vendor != "amd" {
		t.Fatalf("vendors = %+v", snap.GPUs)
	}
	if snap.GPUs[1].Index != 1 {
		t.Fatalf("global index = %d, want 1", snap.GPUs[1].Index)
	}
}

func TestAutoCollectorCacheAndFresh(t *testing.T) {
	memPath := filepath.Join(t.TempDir(), "meminfo")
	_ = os.WriteFile(memPath, []byte("MemTotal: 8000000 kB\nMemAvailable: 4000000 kB\n"), 0o644)
	var calls atomic.Int64
	c := NewCollector(Options{
		GPU:         "nvidia",
		MeminfoPath: memPath,
		CacheTTL:    50 * time.Millisecond,
		Runner: func(ctx context.Context, name string, args ...string) ([]byte, error) {
			calls.Add(1)
			time.Sleep(10 * time.Millisecond)
			return []byte("24576, 4096, 20480\n"), nil
		},
	})
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.Collect(context.Background()); err != nil {
				t.Errorf("Collect: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("runner calls = %d, want 1 (coalesced)", got)
	}
	// Within TTL uses cache.
	if _, err := c.Collect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("runner calls after cached Collect = %d, want 1", got)
	}
	// CollectFresh bypasses cache.
	if _, err := c.CollectFresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("runner calls after CollectFresh = %d, want 2", got)
	}
}

func TestResolveGPUs(t *testing.T) {
	gpus := []GPUDevice{
		{Index: 0, UUID: "GPU-aaaa", Name: "NVIDIA RTX A4500", Vendor: "nvidia"},
		{Index: 1, UUID: "GPU-bbbb", Name: "NVIDIA GeForce GTX 1660 SUPER", Vendor: "nvidia"},
		{Index: 2, UUID: "GPU-cccc", Name: "AMD Radeon RX 7900", Vendor: "amd"},
	}
	for _, spec := range []string{"", "auto"} {
		got, err := ResolveGPUs(gpus, spec)
		if err != nil || len(got) != 3 {
			t.Fatalf("spec=%q -> %+v, %v", spec, got, err)
		}
	}
	got, err := ResolveGPUs(gpus, "0")
	if err != nil || len(got) != 1 || got[0].Index != 0 {
		t.Fatalf("index 0 -> %+v, %v", got, err)
	}
	got, err = ResolveGPUs(gpus, "0,2")
	if err != nil || len(got) != 2 || got[0].Index != 0 || got[1].Index != 2 {
		t.Fatalf("index 0,2 -> %+v, %v", got, err)
	}
	got, err = ResolveGPUs(gpus, "gpu-AAAA")
	if err != nil || len(got) != 1 || got[0].Index != 0 {
		t.Fatalf("uuid -> %+v, %v", got, err)
	}
	got, err = ResolveGPUs(gpus, "name:A4500")
	if err != nil || len(got) != 1 || got[0].Index != 0 {
		t.Fatalf("name -> %+v, %v", got, err)
	}
	for _, bad := range []string{"5", "0,0", "GPU-missing", "name:NoSuch"} {
		if _, err := ResolveGPUs(gpus, bad); err == nil {
			t.Errorf("ResolveGPUs(%q) expected error", bad)
		}
	}
}
