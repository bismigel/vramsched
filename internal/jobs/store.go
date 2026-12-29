package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const maxSnapshotSize = 4 * 1024 * 1024

var errSnapshotUncertain = errors.New("snapshot update uncertain")

type snapshotFile struct {
	path    string
	rename  func(string, string) error
	syncDir func(string) error
}

type snapshotEnvelope struct {
	Version int             `json:"version"`
	Payload json.RawMessage `json:"payload"`
}

func validateSnapshotPayload(payload json.RawMessage) error {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return errors.New("snapshot payload must be one JSON object")
	}
	return nil
}

func marshalSnapshot(payload json.RawMessage) ([]byte, error) {
	if err := validateSnapshotPayload(payload); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(snapshotEnvelope{Version: 1, Payload: payload})
	if err != nil {
		return nil, err
	}
	if len(encoded) > maxSnapshotSize {
		return nil, errors.New("snapshot exceeds size limit")
	}
	return encoded, nil
}

func decodeSnapshot(data []byte) (json.RawMessage, error) {
	if len(data) > maxSnapshotSize {
		return nil, errors.New("snapshot exceeds size limit")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var envelope snapshotEnvelope
	if err := decoder.Decode(&envelope); err != nil {
		return nil, err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("snapshot contains trailing JSON")
		}
		return nil, err
	}
	if envelope.Version != 1 {
		return nil, errors.New("unsupported snapshot version")
	}
	if err := validateSnapshotPayload(envelope.Payload); err != nil {
		return nil, err
	}
	return envelope.Payload, nil
}

func checkSnapshotTarget(path string, requireExisting bool) error {
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) && !requireExisting {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return errors.New("snapshot path is a symlink")
	}
	if !info.Mode().IsRegular() {
		return errors.New("snapshot path is not a regular file")
	}
	if info.Mode().Perm()&0077 != 0 {
		return errors.New("snapshot file is not private")
	}
	return nil
}

func syncSnapshotDirectory(dir string) error {
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := directory.Sync(); err != nil {
		_ = directory.Close()
		return err
	}
	return directory.Close()
}

func (s snapshotFile) load() (json.RawMessage, error) {
	if err := checkSnapshotTarget(s.path, true); err != nil {
		return nil, err
	}
	file, err := os.Open(s.path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("snapshot file is not a private regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, maxSnapshotSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxSnapshotSize {
		return nil, errors.New("snapshot exceeds size limit")
	}
	return decodeSnapshot(data)
}

func (s snapshotFile) save(payload json.RawMessage) error {
	encoded, err := marshalSnapshot(payload)
	if err != nil {
		return err
	}
	if err := checkSnapshotTarget(s.path, false); err != nil {
		return err
	}

	dir := filepath.Dir(s.path)
	temporary, err := os.CreateTemp(dir, ".snapshot-*")
	if err != nil {
		return err
	}
	temporaryName := temporary.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = os.Remove(temporaryName)
		}
	}()

	written, err := temporary.Write(encoded)
	if err != nil {
		_ = temporary.Close()
		return err
	}
	if written != len(encoded) {
		_ = temporary.Close()
		return io.ErrShortWrite
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}

	rename := s.rename
	if rename == nil {
		rename = os.Rename
	}
	if err := rename(temporaryName, s.path); err != nil {
		return err
	}
	renamed = true

	syncDir := s.syncDir
	if syncDir == nil {
		syncDir = syncSnapshotDirectory
	}
	if err := syncDir(dir); err != nil {
		return fmtErrorSnapshotUncertain(err)
	}
	return nil
}

func fmtErrorSnapshotUncertain(err error) error {
	return fmt.Errorf("%w: %w", errSnapshotUncertain, err)
}
