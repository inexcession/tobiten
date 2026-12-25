package main

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/storage/embedded"
)

type storageIdentity struct {
	dataDir  string
	mode     string
	binaries [3]string
}

func identifyStorage(cfg *config.Config) (storageIdentity, error) {
	return identifyStorageContext(context.Background(), cfg)
}

func identifyStorageContext(ctx context.Context, cfg *config.Config) (storageIdentity, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	identity := storageIdentity{mode: cfg.StorageMode}
	var err error
	identity.dataDir, err = embedded.CanonicalPath(cfg.DataDir)
	if err != nil {
		return identity, fmt.Errorf("resolving data directory: %w", err)
	}
	if cfg.StorageMode == "local" {
		binDir, err := embedded.FindBinDirContext(ctx, cfg.PgBin)
		if err != nil {
			return identity, err
		}
		for i, name := range []string{"pg_ctl", "initdb", "postgres"} {
			identity.binaries[i], err = filepath.EvalSymlinks(filepath.Join(binDir, name))
			if err != nil {
				return identity, fmt.Errorf("resolving PostgreSQL binary: %w", err)
			}
		}
	}
	return identity, nil
}

func applyStartupSettings(cfg *config.Config, settings map[string]string, frozen storageIdentity) error {
	return applyStartupSettingsContext(context.Background(), cfg, settings, frozen)
}

func applyStartupSettingsContext(ctx context.Context, cfg *config.Config, settings map[string]string, frozen storageIdentity) error {
	candidate := *cfg
	if err := candidate.ApplySystemSettings(settings); err != nil {
		return fmt.Errorf("persisted startup settings are invalid (configure bootstrap flags/environment/.env and restart): %w", err)
	}
	identity, err := identifyStorageContext(ctx, &candidate)
	if err != nil {
		return fmt.Errorf("persisted storage identity is invalid (configure bootstrap flags/environment/.env and restart): %w", err)
	}
	if identity != frozen {
		return fmt.Errorf("persisted storage identity conflicts with the opened instance: configure TOBITEN_DATA_DIR, TOBITEN_STORAGE_MODE, and TOBITEN_PG_BIN via bootstrap flags/environment/.env and restart")
	}
	candidate.SetResolvedDataDir(identity.dataDir)
	*cfg = candidate
	return nil
}
