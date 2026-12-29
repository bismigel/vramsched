package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sync"
)

const maxQueueJobs = 256

const (
	jobStateQueued      = "queued"
	jobStateDispatching = "dispatching"
)

var (
	errInvalidQueueState    = errors.New("invalid queue state")
	errInvalidJobIdentifier = errors.New("invalid job identifier")
	errJobQueueFull         = errors.New("job queue is full")
	errUnsupportedPreset    = errors.New("unsupported job preset")
)

type jobQueue struct {
	mu       sync.Mutex
	file     snapshotFile
	state    queueState
	poisoned bool
}

type queueState struct {
	Paused bool       `json:"paused"`
	NextID uint64     `json:"next_id"`
	Jobs   []queueJob `json:"jobs"`
}

type queueJob struct {
	ID        uint64 `json:"id"`
	Preset    string `json:"preset"`
	State     string `json:"state"`
	NodeID    string `json:"node_id,omitempty"`
	AttemptID string `json:"attempt_id,omitempty"`
}

func openQueue(file snapshotFile) (*jobQueue, error) {
	payload, err := file.load()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &jobQueue{
				file:  file,
				state: queueState{NextID: 1, Jobs: []queueJob{}},
			}, nil
		}
		return nil, err
	}
	state, err := decodeQueueState(payload)
	if err != nil {
		return nil, err
	}
	return &jobQueue{file: file, state: state}, nil
}

func decodeQueueState(payload json.RawMessage) (queueState, error) {
	if err := validateSnapshotPayload(payload); err != nil {
		return queueState{}, errInvalidQueueState
	}
	var wire struct {
		Paused bool            `json:"paused"`
		NextID uint64          `json:"next_id"`
		Jobs   json.RawMessage `json:"jobs"`
	}
	if err := decodeStrictJSON(payload, &wire); err != nil {
		return queueState{}, errInvalidQueueState
	}
	if len(wire.Jobs) == 0 || bytes.Equal(bytes.TrimSpace(wire.Jobs), []byte("null")) {
		return queueState{}, errInvalidQueueState
	}
	var jobs []queueJob
	if err := decodeStrictJSON(wire.Jobs, &jobs); err != nil {
		return queueState{}, errInvalidQueueState
	}
	state := queueState{Paused: wire.Paused, NextID: wire.NextID, Jobs: jobs}
	if err := validateQueueState(state); err != nil {
		return queueState{}, err
	}
	return state, nil
}

func decodeStrictJSON(data []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("trailing JSON")
		}
		return err
	}
	return nil
}

func validateQueueState(state queueState) error {
	if len(state.Jobs) > maxQueueJobs {
		return errInvalidQueueState
	}
	if state.NextID != uint64(len(state.Jobs))+1 {
		return errInvalidQueueState
	}
	dispatching := 0
	for i, job := range state.Jobs {
		if job.ID != uint64(i+1) || !validPreset(job.Preset) {
			return errInvalidQueueState
		}
		switch job.State {
		case jobStateQueued:
			if job.NodeID != "" || job.AttemptID != "" {
				return errInvalidQueueState
			}
		case jobStateDispatching:
			dispatching++
			if i != 0 || dispatching > 1 || !validIdentifier(job.NodeID) || !validIdentifier(job.AttemptID) {
				return errInvalidQueueState
			}
		default:
			return errInvalidQueueState
		}
	}
	return nil
}

func validPreset(preset string) bool {
	switch preset {
	case "fast", "balanced", "hd":
		return true
	default:
		return false
	}
}

func validIdentifier(identifier string) bool {
	if len(identifier) == 0 || len(identifier) > 64 {
		return false
	}
	for i := 0; i < len(identifier); i++ {
		c := identifier[i]
		alphaNumeric := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		if i == 0 {
			if !alphaNumeric {
				return false
			}
			continue
		}
		if !alphaNumeric && c != '.' && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func cloneQueueState(state queueState) queueState {
	cloned := state
	cloned.Jobs = make([]queueJob, len(state.Jobs))
	copy(cloned.Jobs, state.Jobs)
	return cloned
}

func (q *jobQueue) persist(state queueState) error {
	payload, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if err := q.file.save(payload); err != nil {
		if errors.Is(err, errSnapshotUncertain) {
			q.poisoned = true
		}
		return err
	}
	q.state = state
	return nil
}

func (q *jobQueue) snapshot() (queueState, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.poisoned {
		return queueState{}, errSnapshotUncertain
	}
	return cloneQueueState(q.state), nil
}

func (q *jobQueue) enqueue(preset string) (queueJob, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.poisoned {
		return queueJob{}, errSnapshotUncertain
	}
	if preset == "" {
		preset = "balanced"
	}
	if !validPreset(preset) {
		return queueJob{}, errUnsupportedPreset
	}
	if len(q.state.Jobs) >= maxQueueJobs {
		return queueJob{}, errJobQueueFull
	}
	candidate := cloneQueueState(q.state)
	job := queueJob{ID: candidate.NextID, Preset: preset, State: jobStateQueued}
	candidate.Jobs = append(candidate.Jobs, job)
	candidate.NextID++
	if err := q.persist(candidate); err != nil {
		return queueJob{}, err
	}
	return job, nil
}

func (q *jobQueue) setPaused(paused bool) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.poisoned {
		return errSnapshotUncertain
	}
	if q.state.Paused == paused {
		return nil
	}
	candidate := cloneQueueState(q.state)
	candidate.Paused = paused
	return q.persist(candidate)
}

func (q *jobQueue) claim(nodeID, attemptID string) (queueJob, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.poisoned {
		return queueJob{}, false, errSnapshotUncertain
	}
	if !validIdentifier(nodeID) || !validIdentifier(attemptID) {
		return queueJob{}, false, errInvalidJobIdentifier
	}
	if q.state.Paused || len(q.state.Jobs) == 0 {
		return queueJob{}, false, nil
	}
	for _, job := range q.state.Jobs {
		if job.State == jobStateDispatching {
			return queueJob{}, false, nil
		}
	}
	index := -1
	for i, job := range q.state.Jobs {
		if job.State == jobStateQueued {
			index = i
			break
		}
	}
	if index < 0 {
		return queueJob{}, false, nil
	}
	candidate := cloneQueueState(q.state)
	candidate.Jobs[index].NodeID = nodeID
	candidate.Jobs[index].AttemptID = attemptID
	candidate.Jobs[index].State = jobStateDispatching
	if err := q.persist(candidate); err != nil {
		return queueJob{}, false, err
	}
	return candidate.Jobs[index], true, nil
}
