package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/jackc/pgx/v5/pgxpool"
)

type ReadResult[E, S any] struct {
	ErrorLogs  E
	SuccessLogs S
}

func getDbPool(ctx context.Context, url string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	return pgxpool.NewWithConfig(ctx, cfg)
}

func hashSlice[T any](rows []T) (string, error) {
	b, err := json.Marshal(rows)
	if err != nil {
		return "", fmt.Errorf("marshal rows: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func writeToFile[T any](filePath string, object *T) error {

	if object == nil {
		return nil
	}

	folderPath := os.Getenv("MIGRATION_RESULTS_FOLDER")
	if folderPath == "" {
		return fmt.Errorf("MIGRATION_RESULTS_FOLDER is not set")
	}

	filePath = filepath.Join(folderPath, filePath)

	payload, marshalErr := json.MarshalIndent(object, "", "  ")
	if marshalErr != nil {
		return fmt.Errorf("marshal errors for %s: %w", filePath, marshalErr)
	}

	// Creates the file or truncates and overwrites it if it already exists on the volume.
	if writeErr := os.WriteFile(filePath, payload, 0o644); writeErr != nil {
		return fmt.Errorf("write error file %s: %w", filePath, writeErr)
	}

	return nil
}

func readFile[E, S any](errorsPath, successPath string) (ReadResult[E, S], error) {
	var out ReadResult[E, S]

	if errorsPath != "" {
		rawErrs, err := os.ReadFile(errorsPath)
		if err != nil {
			return out, fmt.Errorf("read errors file: %w", err)
		}
		if len(rawErrs) > 0 {
			var errlogs E
			if err := json.Unmarshal(rawErrs, &errlogs); err != nil {
				return out, fmt.Errorf("unmarshal errors json: %w", err)
			}
			out.ErrorLogs = errlogs
		}
	}

	if successPath != "" {
		rawSucc, err := os.ReadFile(successPath)
		if err != nil {
			return out, fmt.Errorf("read success file: %w", err)
		}
		if len(rawSucc) > 0 {
			var successLogs S
			if err := json.Unmarshal(rawSucc, &successLogs); err != nil {
				return out, fmt.Errorf("unmarshal success json: %w", err)
			}
			out.SuccessLogs = successLogs
		}
	}

	return out, nil
}
