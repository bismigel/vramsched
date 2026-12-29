package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestQueueLifecycleAndDetachedSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	queue, err := openQueue(snapshotFile{path: path})
	if err != nil {
		t.Fatal(err)
	}
	state, err := queue.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if state.Paused || state.NextID != 1 || len(state.Jobs) != 0 || state.Jobs == nil {
		t.Fatalf("initial state = %+v", state)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("opening a missing queue created %v", err)
	}

	for i, preset := range []string{"", "fast", "hd"} {
		job, err := queue.enqueue(preset)
		if err != nil {
			t.Fatal(err)
		}
		if job.ID != uint64(i+1) || job.State != jobStateQueued {
			t.Fatalf("enqueued job = %+v", job)
		}
		if i == 0 && job.Preset != "balanced" {
			t.Fatalf("default preset = %q", job.Preset)
		}
	}
	detached, err := queue.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	detached.Jobs[0].Preset = "hd"
	detached.Jobs = append(detached.Jobs, queueJob{ID: 99})
	fresh, err := queue.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Jobs[0].Preset != "balanced" || len(fresh.Jobs) != 3 || fresh.NextID != 4 {
		t.Fatalf("snapshot was not detached: %+v", fresh)
	}

	reopened, err := openQueue(snapshotFile{path: path})
	if err != nil {
		t.Fatal(err)
	}
	state, err = reopened.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if state.NextID != 4 || len(state.Jobs) != 3 {
		t.Fatalf("reopened state = %+v", state)
	}
	for i, job := range state.Jobs {
		if job.ID != uint64(i+1) || job.State != jobStateQueued {
			t.Fatalf("job %d = %+v", i, job)
		}
	}
}

func TestQueueLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	queue, err := openQueue(snapshotFile{path: path})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < maxQueueJobs; i++ {
		if _, err := queue.enqueue("balanced"); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	if _, err := queue.enqueue("fast"); err == nil {
		t.Fatal("queue accepted a record beyond the limit")
	}
	state, err := queue.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Jobs) != maxQueueJobs || state.NextID != maxQueueJobs+1 || state.Jobs[maxQueueJobs-1].ID != maxQueueJobs {
		t.Fatalf("full state = %+v", state)
	}
}

func TestQueueRejectsInvalidPresetsAndIdentifiers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	queue, err := openQueue(snapshotFile{path: path})
	if err != nil {
		t.Fatal(err)
	}
	for _, preset := range []string{"fast ", " balanced", "HD", "unknown"} {
		if _, err := queue.enqueue(preset); err == nil {
			t.Fatalf("preset %q was accepted", preset)
		}
	}
	state, err := queue.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if state.NextID != 1 || len(state.Jobs) != 0 {
		t.Fatalf("invalid presets changed state: %+v", state)
	}

	invalid := []struct {
		node, attempt string
	}{
		{"", "attempt"},
		{".node", "attempt"},
		{"node/name", "attempt"},
		{"nøde", "attempt"},
		{"node", ""},
		{"node", "-attempt"},
		{"node", "attempt name"},
		{string(make([]byte, 65)), "attempt"},
	}
	for _, test := range invalid {
		if _, ok, err := queue.claim(test.node, test.attempt); err == nil || ok {
			t.Fatalf("claim(%q, %q) = ok %v, err %v", test.node, test.attempt, ok, err)
		}
	}
	if err := queue.setPaused(true); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := queue.claim("bad node", "attempt"); err == nil || ok {
		t.Fatalf("paused claim validated incorrectly: ok %v, err %v", ok, err)
	}
}

func TestQueueReopenKeepsDispatchIntent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	queue, err := openQueue(snapshotFile{path: path})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := queue.enqueue("fast"); err != nil {
		t.Fatal(err)
	}
	claimed, ok, err := queue.claim("node.one", "attempt-1")
	if err != nil || !ok || claimed.State != jobStateDispatching {
		t.Fatalf("claim = %+v, %v, %v", claimed, ok, err)
	}
	if err := queue.setPaused(true); err != nil {
		t.Fatal(err)
	}

	reopened, err := openQueue(snapshotFile{path: path})
	if err != nil {
		t.Fatal(err)
	}
	state, err := reopened.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !state.Paused || len(state.Jobs) != 1 || state.Jobs[0].State != jobStateDispatching || state.Jobs[0].NodeID != "node.one" || state.Jobs[0].AttemptID != "attempt-1" {
		t.Fatalf("reopened state = %+v", state)
	}
	if _, ok, err := reopened.claim("other", "other"); err != nil || ok {
		t.Fatalf("reopened claim = ok %v, err %v", ok, err)
	}
	if err := reopened.setPaused(false); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := reopened.claim("other", "other"); err != nil || ok {
		t.Fatalf("claim after unpause = ok %v, err %v", ok, err)
	}
}

func writeQueuePayload(t *testing.T, path, payload string) {
	t.Helper()
	encoded, err := marshalSnapshot(json.RawMessage(payload))
	if err != nil {
		t.Fatal(err)
	}
	writeSnapshotFixture(t, path, encoded, 0600)
}

func TestQueueRejectsInvalidPersistedPayloadsWithoutRewrite(t *testing.T) {
	tests := []struct {
		name    string
		payload string
	}{
		{"missing jobs", `{"next_id":1}`},
		{"null jobs", `{"next_id":1,"jobs":null}`},
		{"unknown state field", `{"next_id":1,"jobs":[],"extra":true}`},
		{"unknown job field", `{"next_id":2,"jobs":[{"id":1,"preset":"fast","state":"queued","extra":true}]}`},
		{"next id", `{"next_id":2,"jobs":[]}`},
		{"job id", `{"next_id":2,"jobs":[{"id":2,"preset":"fast","state":"queued"}]}`},
		{"preset", `{"next_id":2,"jobs":[{"id":1,"preset":"other","state":"queued"}]}`},
		{"state", `{"next_id":2,"jobs":[{"id":1,"preset":"fast","state":"done"}]}`},
		{"queued intent", `{"next_id":2,"jobs":[{"id":1,"preset":"fast","state":"queued","node_id":"node"}]}`},
		{"dispatching not first", `{"next_id":3,"jobs":[{"id":1,"preset":"fast","state":"queued"},{"id":2,"preset":"fast","state":"dispatching","node_id":"node","attempt_id":"attempt"}]}`},
		{"dispatching missing intent", `{"next_id":2,"jobs":[{"id":1,"preset":"fast","state":"dispatching"}]}`},
		{"dispatching bad identifier", `{"next_id":2,"jobs":[{"id":1,"preset":"fast","state":"dispatching","node_id":".bad","attempt_id":"attempt"}]}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "queue.json")
			writeQueuePayload(t, path, test.payload)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := openQueue(snapshotFile{path: path}); err == nil {
				t.Fatal("invalid payload was accepted")
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("invalid payload was rewritten")
			}
		})
	}
}

func TestQueueDecoderRetainsStandardJSONSemantics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	writeQueuePayload(t, path, `{"Paused":false,"Next_ID":0,"next_id":2,"Jobs":[{"ID":1,"PRESET":"fast","STATE":"queued"}]}`)
	queue, err := openQueue(snapshotFile{path: path})
	if err != nil {
		t.Fatal(err)
	}
	state, err := queue.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if state.NextID != 2 || len(state.Jobs) != 1 || state.Jobs[0].ID != 1 || state.Jobs[0].Preset != "fast" {
		t.Fatalf("decoded state = %+v", state)
	}
}

func TestQueuePauseAndClaimOrderings(t *testing.T) {
	t.Run("pause wins", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "queue.json")
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		file := snapshotFile{path: path, rename: func(old, new string) error {
			started <- struct{}{}
			<-release
			return os.Rename(old, new)
		}}
		queue, err := openQueue(file)
		if err != nil {
			t.Fatal(err)
		}
		paused := make(chan error, 1)
		go func() { paused <- queue.setPaused(true) }()
		<-started
		claimed := make(chan error, 1)
		go func() {
			_, ok, err := queue.claim("node", "attempt")
			if ok {
				claimed <- errors.New("claim succeeded after pause")
				return
			}
			claimed <- err
		}()
		close(release)
		if err := <-paused; err != nil {
			t.Fatal(err)
		}
		if err := <-claimed; err != nil {
			t.Fatal(err)
		}
		state, err := queue.snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if !state.Paused || len(state.Jobs) != 0 {
			t.Fatalf("pause/claim state = %+v", state)
		}
	})

	t.Run("claim wins", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "queue.json")
		queue, err := openQueue(snapshotFile{path: path})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := queue.enqueue("fast"); err != nil {
			t.Fatal(err)
		}
		started := make(chan struct{}, 2)
		release := make(chan struct{})
		queue.file.rename = func(old, new string) error {
			started <- struct{}{}
			<-release
			return os.Rename(old, new)
		}
		claimed := make(chan error, 1)
		go func() {
			_, ok, err := queue.claim("node", "attempt")
			if !ok && err == nil {
				claimed <- errors.New("claim did not succeed")
				return
			}
			claimed <- err
		}()
		<-started
		paused := make(chan error, 1)
		go func() { paused <- queue.setPaused(true) }()
		close(release)
		if err := <-claimed; err != nil {
			t.Fatal(err)
		}
		if err := <-paused; err != nil {
			t.Fatal(err)
		}
		state, err := queue.snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if !state.Paused || len(state.Jobs) != 1 || state.Jobs[0].State != jobStateDispatching {
			t.Fatalf("claim/pause state = %+v", state)
		}
	})
}

func TestQueueConcurrentClaimsAreSerialized(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	queue, err := openQueue(snapshotFile{path: path})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := queue.enqueue("fast"); err != nil {
		t.Fatal(err)
	}
	const workers = 8
	type claimResult struct {
		ok  bool
		err error
	}
	start := make(chan struct{})
	results := make(chan claimResult, workers)
	paused := make(chan error, 1)
	for i := 0; i < workers; i++ {
		go func(i int) {
			<-start
			_, ok, err := queue.claim(fmt.Sprintf("node-%d", i), fmt.Sprintf("attempt-%d", i))
			results <- claimResult{ok: ok, err: err}
		}(i)
	}
	go func() {
		<-start
		paused <- queue.setPaused(true)
	}()
	close(start)
	successes := 0
	for i := 0; i < workers; i++ {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.ok {
			successes++
		}
	}
	if err := <-paused; err != nil {
		t.Fatal(err)
	}
	state, err := queue.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !state.Paused || len(state.Jobs) != 1 {
		t.Fatalf("concurrent state = %+v", state)
	}
	if successes > 1 || successes == 1 && state.Jobs[0].State != jobStateDispatching || successes == 0 && state.Jobs[0].State != jobStateQueued {
		t.Fatalf("claims = %d, state = %+v", successes, state)
	}
}

func TestQueuePreRenameFailurePreservesState(t *testing.T) {
	t.Run("enqueue", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "queue.json")
		renameErr := errors.New("injected rename failure")
		queue, err := openQueue(snapshotFile{path: path, rename: func(string, string) error { return renameErr }})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := queue.enqueue("fast"); !errors.Is(err, renameErr) {
			t.Fatalf("enqueue error = %v", err)
		}
		state, err := queue.snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if state.NextID != 1 || len(state.Jobs) != 0 {
			t.Fatalf("state after failed enqueue = %+v", state)
		}
		reopened, err := openQueue(snapshotFile{path: path})
		if err != nil {
			t.Fatal(err)
		}
		job, err := reopened.enqueue("fast")
		if err != nil || job.ID != 1 {
			t.Fatalf("reopened enqueue = %+v, %v", job, err)
		}
		requireNoSnapshotTemps(t, filepath.Dir(path))
	})

	t.Run("claim", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "queue.json")
		queue, err := openQueue(snapshotFile{path: path})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := queue.enqueue("fast"); err != nil {
			t.Fatal(err)
		}
		renameErr := errors.New("injected rename failure")
		queue.file.rename = func(string, string) error { return renameErr }
		if _, ok, err := queue.claim("node", "attempt"); !errors.Is(err, renameErr) || ok {
			t.Fatalf("claim = ok %v, err %v", ok, err)
		}
		state, err := queue.snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if state.Jobs[0].State != jobStateQueued || state.Jobs[0].NodeID != "" {
			t.Fatalf("state after failed claim = %+v", state)
		}
		reopened, err := openQueue(snapshotFile{path: path})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := reopened.claim("node", "attempt"); err != nil || !ok {
			t.Fatalf("reopened claim = ok %v, err %v", ok, err)
		}
	})
}

func TestQueuePostRenameFailurePoisonsAndReopenSeesIntent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.json")
	queue, err := openQueue(snapshotFile{path: path})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := queue.enqueue("fast"); err != nil {
		t.Fatal(err)
	}
	syncErr := errors.New("injected directory sync failure")
	queue.file.syncDir = func(string) error { return syncErr }
	if _, ok, err := queue.claim("node", "attempt"); !errors.Is(err, errSnapshotUncertain) || !errors.Is(err, syncErr) || ok {
		t.Fatalf("claim = ok %v, err %v", ok, err)
	}
	if _, err := queue.snapshot(); !errors.Is(err, errSnapshotUncertain) {
		t.Fatalf("snapshot error = %v", err)
	}
	if _, err := queue.enqueue("fast"); !errors.Is(err, errSnapshotUncertain) {
		t.Fatalf("enqueue error = %v", err)
	}
	if err := queue.setPaused(true); !errors.Is(err, errSnapshotUncertain) {
		t.Fatalf("pause error = %v", err)
	}
	if _, ok, err := queue.claim("node", "attempt"); !errors.Is(err, errSnapshotUncertain) || ok {
		t.Fatalf("claim error = ok %v, %v", ok, err)
	}

	reopened, err := openQueue(snapshotFile{path: path})
	if err != nil {
		t.Fatal(err)
	}
	state, err := reopened.snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Jobs) != 1 || state.Jobs[0].State != jobStateDispatching || state.Jobs[0].NodeID != "node" {
		t.Fatalf("reopened state = %+v", state)
	}
	if _, ok, err := reopened.claim("other", "other"); err != nil || ok {
		t.Fatalf("reopened claim = ok %v, err %v", ok, err)
	}
	requireNoSnapshotTemps(t, filepath.Dir(path))
}
