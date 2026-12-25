package scheduler

import (
	"context"
	"log/slog"
	"time"

	"github.com/bismigel/vramsched/internal/manager"
)

// Sweeper periodically applies idle-TTL transitions to non-pinned models.
type Sweeper struct {
	manager  *manager.Manager
	interval time.Duration
	logger   *slog.Logger
}

// NewSweeper constructs an idle sweeper. A non-positive interval defaults to 15s.
func NewSweeper(mgr *manager.Manager, interval time.Duration, logger *slog.Logger) *Sweeper {
	if interval <= 0 {
		interval = 15 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Sweeper{manager: mgr, interval: interval, logger: logger}
}

// Run blocks until ctx is cancelled, sweeping once per interval with a bounded
// per-sweep timeout so a stuck driver cannot block the sweeper forever.
func (s *Sweeper) Run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			timeout := s.interval
			if timeout < 5*time.Second {
				timeout = 5 * time.Second
			}
			if timeout > 30*time.Second {
				timeout = 30 * time.Second
			}
			sweepCtx, cancel := context.WithTimeout(ctx, timeout)
			s.manager.SweepIdle(sweepCtx, now)
			cancel()
		}
	}
}
