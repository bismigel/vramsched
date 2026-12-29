package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeSnapshotFixture(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func requireNoSnapshotTemps(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".snapshot-") {
			t.Errorf("temporary snapshot file left behind: %s", entry.Name())
		}
	}
}

func requireSnapshotPayload(t *testing.T, got, want json.RawMessage) {
	t.Helper()
	if !bytes.Equal(got, want) {
		t.Fatalf("payload mismatch: got %s, want %s", got, want)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	store := snapshotFile{path: path}
	payload := json.RawMessage(`{"queue":[{"id":"one","count":2}],"enabled":true}`)

	if err := store.save(payload); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("snapshot mode = %o, want 600", info.Mode().Perm())
	}
	got, err := store.load()
	if err != nil {
		t.Fatal(err)
	}
	requireSnapshotPayload(t, got, payload)
	requireNoSnapshotTemps(t, dir)

	replacement := json.RawMessage(`{"queue":[],"enabled":false}`)
	if err := store.save(replacement); err != nil {
		t.Fatal(err)
	}
	got, err = store.load()
	if err != nil {
		t.Fatal(err)
	}
	requireSnapshotPayload(t, got, replacement)
	requireNoSnapshotTemps(t, dir)
}

func TestSnapshotAbsent(t *testing.T) {
	dir := t.TempDir()
	store := snapshotFile{path: filepath.Join(dir, "state.json")}
	_, err := store.load()
	if err == nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("load error = %v, want os.ErrNotExist", err)
	}
	if _, statErr := os.Stat(store.path); !os.IsNotExist(statErr) {
		t.Fatalf("load initialized missing state: %v", statErr)
	}
	requireNoSnapshotTemps(t, dir)
}

func TestSnapshotInvalidPayloadPreservesOldState(t *testing.T) {
	tests := []struct {
		name    string
		payload json.RawMessage
	}{
		{name: "nil", payload: nil},
		{name: "null", payload: json.RawMessage(`null`)},
		{name: "array", payload: json.RawMessage(`[]`)},
		{name: "string", payload: json.RawMessage(`"value"`)},
		{name: "number", payload: json.RawMessage(`1`)},
		{name: "malformed", payload: json.RawMessage(`{"broken":`)},
		{name: "trailing document", payload: json.RawMessage(`{"old":true} {"new":true}`)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			store := snapshotFile{path: filepath.Join(dir, "state.json")}
			old := json.RawMessage(`{"old":true}`)
			if err := store.save(old); err != nil {
				t.Fatal(err)
			}
			if err := store.save(test.payload); err == nil {
				t.Fatal("invalid payload was accepted")
			}
			got, err := store.load()
			if err != nil {
				t.Fatal(err)
			}
			requireSnapshotPayload(t, got, old)
			requireNoSnapshotTemps(t, dir)
		})
	}
}

func TestSnapshotRejectsInvalidEnvelopes(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{name: "wrong version", data: `{"version":2,"payload":{}}`},
		{name: "unknown field", data: `{"version":1,"payload":{},"extra":true}`},
		{name: "trailing document", data: `{"version":1,"payload":{}} {"version":1,"payload":{}}`},
		{name: "trailing garbage", data: `{"version":1,"payload":{}} garbage`},
		{name: "null payload", data: `{"version":1,"payload":null}`},
		{name: "array payload", data: `{"version":1,"payload":[]}`},
		{name: "missing version", data: `{"payload":{}}`},
		{name: "missing payload", data: `{"version":1}`},
		{name: "empty", data: ``},
		{name: "partial", data: `{"version":1,"payload":{}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.json")
			writeSnapshotFixture(t, path, []byte(test.data), 0600)
			store := snapshotFile{path: path}
			if _, err := store.load(); err == nil {
				t.Fatal("invalid envelope was accepted")
			}
		})
	}
}

func snapshotPayloadForSize(size int) json.RawMessage {
	base := `{"version":1,"payload":{"data":""}}`
	stringLength := size - len(base)
	if stringLength < 0 {
		panic("snapshot size is smaller than envelope")
	}
	return json.RawMessage(`{"data":"` + strings.Repeat("a", stringLength) + `"}`)
}

func TestSnapshotSizeCap(t *testing.T) {
	t.Run("load exact limit", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "state.json")
		payload := snapshotPayloadForSize(maxSnapshotSize)
		encoded, err := marshalSnapshot(payload)
		if err != nil {
			t.Fatal(err)
		}
		if len(encoded) != maxSnapshotSize {
			t.Fatalf("encoded size = %d, want %d", len(encoded), maxSnapshotSize)
		}
		writeSnapshotFixture(t, path, encoded, 0600)
		if _, err := (snapshotFile{path: path}).load(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("load over limit", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "state.json")
		payload := snapshotPayloadForSize(maxSnapshotSize + 1)
		encoded, err := marshalSnapshot(payload)
		if err == nil {
			encoded, err = json.Marshal(snapshotEnvelope{Version: 1, Payload: payload})
			if err != nil {
				t.Fatal(err)
			}
		}
		writeSnapshotFixture(t, path, encoded, 0600)
		if _, err := (snapshotFile{path: path}).load(); err == nil {
			t.Fatal("oversize snapshot was accepted")
		}
	})

	t.Run("save exact limit", func(t *testing.T) {
		dir := t.TempDir()
		store := snapshotFile{path: filepath.Join(dir, "state.json")}
		payload := snapshotPayloadForSize(maxSnapshotSize)
		if err := store.save(payload); err != nil {
			t.Fatal(err)
		}
		requireNoSnapshotTemps(t, dir)
	})

	t.Run("save over limit preserves old state", func(t *testing.T) {
		dir := t.TempDir()
		store := snapshotFile{path: filepath.Join(dir, "state.json")}
		old := json.RawMessage(`{"old":true}`)
		if err := store.save(old); err != nil {
			t.Fatal(err)
		}
		if err := store.save(snapshotPayloadForSize(maxSnapshotSize + 1)); err == nil {
			t.Fatal("oversize payload was accepted")
		}
		got, err := store.load()
		if err != nil {
			t.Fatal(err)
		}
		requireSnapshotPayload(t, got, old)
		requireNoSnapshotTemps(t, dir)
	})
}

func TestSnapshotRejectsNonPrivateFiles(t *testing.T) {
	for _, mode := range []os.FileMode{0644, 0640, 0604} {
		t.Run(mode.String(), func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "state.json")
			writeSnapshotFixture(t, path, []byte(`{"version":1,"payload":{"old":true}}`), mode)
			store := snapshotFile{path: path}
			if _, err := store.load(); err == nil {
				t.Fatal("non-private snapshot was loaded")
			}
			if err := store.save(json.RawMessage(`{"new":true}`)); err == nil {
				t.Fatal("non-private snapshot was replaced")
			}
			requireNoSnapshotTemps(t, dir)
		})
	}
}

func TestSnapshotRejectsSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.json")
	path := filepath.Join(dir, "state.json")
	writeSnapshotFixture(t, target, []byte(`{"version":1,"payload":{"old":true}}`), 0600)
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	store := snapshotFile{path: path}
	if _, err := store.load(); err == nil {
		t.Fatal("symlinked snapshot was loaded")
	}
	if err := store.save(json.RawMessage(`{"new":true}`)); err == nil {
		t.Fatal("symlinked snapshot was replaced")
	}
	requireNoSnapshotTemps(t, dir)
}

func TestSnapshotPreRenameFailurePreservesStateAndCleansTemp(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	old := json.RawMessage(`{"old":true}`)
	if err := (snapshotFile{path: path}).save(old); err != nil {
		t.Fatal(err)
	}
	renameErr := errors.New("injected rename failure")
	store := snapshotFile{
		path: path,
		rename: func(string, string) error {
			return renameErr
		},
	}
	if err := store.save(json.RawMessage(`{"new":true}`)); !errors.Is(err, renameErr) {
		t.Fatalf("save error = %v, want rename error", err)
	}
	got, err := (snapshotFile{path: path}).load()
	if err != nil {
		t.Fatal(err)
	}
	requireSnapshotPayload(t, got, old)
	requireNoSnapshotTemps(t, dir)
}

func TestSnapshotPostRenameSyncFailureIsUncertain(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	old := json.RawMessage(`{"old":true}`)
	if err := (snapshotFile{path: path}).save(old); err != nil {
		t.Fatal(err)
	}
	newPayload := json.RawMessage(`{"new":true}`)
	syncErr := errors.New("injected directory sync failure")
	store := snapshotFile{
		path:   path,
		rename: os.Rename,
		syncDir: func(gotDir string) error {
			if gotDir != dir {
				t.Errorf("sync directory = %q, want %q", gotDir, dir)
			}
			return syncErr
		},
	}
	err := store.save(newPayload)
	if !errors.Is(err, errSnapshotUncertain) || !errors.Is(err, syncErr) {
		t.Fatalf("save error = %v, want uncertain and sync errors", err)
	}
	got, loadErr := (snapshotFile{path: path}).load()
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	requireSnapshotPayload(t, got, newPayload)
	requireNoSnapshotTemps(t, dir)
}

func TestSnapshotDecoderAcceptsStandardEnvelopeSemantics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	writeSnapshotFixture(t, path, []byte(`{"Version":2,"version":1,"Payload":{"value":1}}`), 0600)
	got, err := (snapshotFile{path: path}).load()
	if err != nil {
		t.Fatal(err)
	}
	requireSnapshotPayload(t, got, json.RawMessage(`{"value":1}`))
}

func TestSnapshotLoadReadIsBounded(t *testing.T) {
	// The limit reader must reject an oversize file even when its valid prefix is
	// followed by another document; no unbounded read is needed for this check.
	path := filepath.Join(t.TempDir(), "state.json")
	payload := snapshotPayloadForSize(maxSnapshotSize + 1)
	encoded, err := json.Marshal(snapshotEnvelope{Version: 1, Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	writeSnapshotFixture(t, path, encoded, 0600)
	_, err = (snapshotFile{path: path}).load()
	if err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("oversize load error = %v", err)
	}
}
