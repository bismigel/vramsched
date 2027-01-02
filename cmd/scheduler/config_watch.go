package main

import (
	"context"
	"crypto/sha256"
	"log/slog"
	"os"
	"time"

	"github.com/bismigel/vramsched/internal/config"
)

// configWatchEnabled reports whether the startup file should be watched.
func configWatchEnabled(cfg *config.Config, configPath string) bool {
	return configPath != "" && cfg != nil && !cfg.Demo && cfg.Server.ConfigWatch
}

// watchConfig polls the startup config and reloads after its contents have
// stopped changing. The hook is only used by tests to observe change detection;
// production callers use watchConfig.
func watchConfig(
	ctx context.Context,
	configPath string,
	r reloader,
	logger *slog.Logger,
	pollInterval, debounceStep, debounceMax time.Duration,
) {
	watchConfigWithHook(ctx, configPath, r, logger, pollInterval, debounceStep, debounceMax, nil)
}

func watchConfigWithHook(
	ctx context.Context,
	configPath string,
	r reloader,
	logger *slog.Logger,
	pollInterval, debounceStep, debounceMax time.Duration,
	changeDetected func(),
) {
	watchConfigWithHooks(ctx, configPath, r, logger, pollInterval, debounceStep, debounceMax, changeDetected, nil)
}

func watchConfigWithHooks(
	ctx context.Context,
	configPath string,
	r reloader,
	logger *slog.Logger,
	pollInterval, debounceStep, debounceMax time.Duration,
	changeDetected func(),
	ready chan<- struct{},
) {
	defer func() {
		if recovered := recover(); recovered != nil {
			logger.Warn("config watcher panic", "panic", recovered)
		}
	}()

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	var lastHash [sha256.Size]byte
	var haveHash bool
	var unreadable bool

	readHash := func() ([sha256.Size]byte, error) {
		data, err := os.ReadFile(configPath)
		if err != nil {
			return [sha256.Size]byte{}, err
		}
		return sha256.Sum256(data), nil
	}

	// Establish the baseline before the first tick so startup never reloads.
	hash, err := readHash()
	if err != nil {
		unreadable = true
		logger.Warn("config watch read failed", "path", configPath, "error", err)
	} else {
		lastHash = hash
		haveHash = true
	}
	if ready != nil {
		close(ready)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		// The poll ticker only detects NEW changes; a pending debounce
		// below blocks on its own timer instead of waiting for ticks.
		hash, err := readHash()
		if err != nil {
			if !unreadable {
				logger.Warn("config watch read failed", "path", configPath, "error", err)
			}
			unreadable = true
			continue
		}
		if unreadable {
			logger.Info("config watch recovered", "path", configPath)
			unreadable = false
		}
		if !haveHash {
			// If the watcher started while the file was unreadable, the
			// first readable content is still only a baseline.
			lastHash = hash
			haveHash = true
			continue
		}
		if hash == lastHash {
			continue
		}

		pendingHash := hash
		firstChange := time.Now()
		if changeDetected != nil {
			changeDetected()
		}

		// Trailing-edge debounce on a timer: wait debounceStep, re-read,
		// and restart the wait while the content keeps changing, up to
		// debounceMax total. Cancellation stays prompt via ctx.Done.
		timer := time.NewTimer(debounceStep)
		fire := false
	debounceLoop:
		for {
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			now := time.Now()
			hash, err := readHash()
			if err != nil {
				// A read failure cancels the pending debounce. Keep the
				// last successful hash so a restored file is compared
				// correctly.
				if !unreadable {
					logger.Warn("config watch read failed", "path", configPath, "error", err)
				}
				unreadable = true
				break debounceLoop
			}
			if unreadable {
				logger.Info("config watch recovered", "path", configPath)
				unreadable = false
			}
			if !haveHash {
				lastHash = hash
				haveHash = true
				break debounceLoop
			}
			if hash == lastHash {
				// The change was reverted before the debounce completed:
				// there is no net content change to apply.
				break debounceLoop
			}
			if hash == pendingHash {
				// The timer expired with stable content: a full
				// debounceStep of quiet reached the trailing edge.
				fire = true
				break debounceLoop
			}
			// Content changed again: restart the trailing-edge wait but
			// retain firstChange so continuous writes cannot postpone
			// the reload past debounceMax.
			pendingHash = hash
			if now.Sub(firstChange) >= debounceMax {
				fire = true
				break debounceLoop
			}
			timer.Reset(debounceStep)
		}
		timer.Stop()
		if !fire {
			continue
		}
		// Do not invoke Reload after cancellation, even if the timer and
		// ctx.Done become ready together.
		select {
		case <-ctx.Done():
			return
		default:
		}
		// Record the detected content before calling Reload. A failed
		// reload is retried only after another content change.
		lastHash = pendingHash
		reloadAndLog(r, logger)
	}
}
