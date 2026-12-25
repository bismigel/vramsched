package driver

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// PinnedOptions configures a statically running model endpoint.
type PinnedOptions struct {
	ID                string
	Endpoint          string
	VRAMRequiredMB    int64
	HostRAMRequiredMB int64
}

// PinnedDriver is a passthrough driver for permanently resident services such
// as Whisper, TTS, and embedding servers. It is never slept, stopped, or evicted.
type PinnedDriver struct {
	id                string
	endpoint          string
	vramRequiredMB    int64
	hostRAMRequiredMB int64
}

var _ EngineDriver = (*PinnedDriver)(nil)

// NewPinnedDriver validates options and returns a pinned driver.
func NewPinnedDriver(opts PinnedOptions) (*PinnedDriver, error) {
	if strings.TrimSpace(opts.ID) == "" {
		return nil, errors.New("pinned driver: id is required")
	}
	u, err := url.Parse(opts.Endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("pinned driver: invalid http(s) endpoint %q", opts.Endpoint)
	}
	if opts.VRAMRequiredMB < 0 || opts.HostRAMRequiredMB < 0 {
		return nil, errors.New("pinned driver: memory requirements must be >= 0")
	}
	return &PinnedDriver{
		id:                opts.ID,
		endpoint:          strings.TrimRight(opts.Endpoint, "/"),
		vramRequiredMB:    opts.VRAMRequiredMB,
		hostRAMRequiredMB: opts.HostRAMRequiredMB,
	}, nil
}

func (d *PinnedDriver) ID() string { return d.id }

func (d *PinnedDriver) State(ctx context.Context) (State, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	default:
		return StateActive, nil
	}
}

// Acquire immediately returns the static endpoint; pinned services are always up.
func (d *PinnedDriver) Acquire(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return d.endpoint, nil
}

// Release is a no-op for pinned services.
func (d *PinnedDriver) Release(ctx context.Context, target State) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !IsRestingState(target) {
		return fmt.Errorf("%w: %s", ErrUnsupportedTarget, target)
	}
	return nil
}

func (d *PinnedDriver) VRAMRequiredMB() int64    { return d.vramRequiredMB }
func (d *PinnedDriver) HostRAMRequiredMB() int64 { return d.hostRAMRequiredMB }
func (d *PinnedDriver) IsPinned() bool           { return true }

// SupportsState reports no sleep/stop support because pinned drivers are never evicted.
func (d *PinnedDriver) SupportsState(State) bool { return false }

// Endpoint returns the static base URL.
func (d *PinnedDriver) Endpoint() string { return d.endpoint }
