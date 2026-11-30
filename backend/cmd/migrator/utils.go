package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
)

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func removeIfExists(path string) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("could not remove %s: %v", path, err)
	}
}

func loadJSON[T any](path string) (T, error) {
	var v T
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return v, nil
	}
	if err != nil {
		return v, err
	}
	if err = json.Unmarshal(data, &v); err != nil {
		return v, err
	}
	return v, nil
}

// writeJSONAtomic write to a temp file then renames, so a crash mid-write
// never leaves a half-written errors/success file.
func writeJSONAtomic(path string, v any) error {
	data, err := json.MarshalIndent(v, "", " ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

type ReadResult[E, S any] struct {
	ErrorLogs   E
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

// func writeToFile[T any](filePath string, object *T) error {

// 	if object == nil {
// 		return nil
// 	}

// 	folderPath := os.Getenv("MIGRATION_RESULTS_FOLDER")
// 	if folderPath == "" {
// 		return fmt.Errorf("MIGRATION_RESULTS_FOLDER is not set")
// 	}

// 	filePath = filepath.Join(folderPath, filePath)

// 	payload, marshalErr := json.MarshalIndent(object, "", "  ")
// 	if marshalErr != nil {
// 		return fmt.Errorf("marshal errors for %s: %w", filePath, marshalErr)
// 	}

// 	// Creates the file or truncates and overwrites it if it already exists on the volume.
// 	if writeErr := os.WriteFile(filePath, payload, 0o644); writeErr != nil {
// 		return fmt.Errorf("write error file %s: %w", filePath, writeErr)
// 	}

// 	return nil
// }

// func readFile[E, S any](errorsPath, successPath string) (ReadResult[E, S], error) {
// 	var out ReadResult[E, S]

// 	if errorsPath != "" {
// 		rawErrs, err := os.ReadFile(errorsPath)
// 		if err != nil {
// 			return out, fmt.Errorf("read errors file: %w", err)
// 		}
// 		if len(rawErrs) > 0 {
// 			var errlogs E
// 			if err := json.Unmarshal(rawErrs, &errlogs); err != nil {
// 				return out, fmt.Errorf("unmarshal errors json: %w", err)
// 			}
// 			out.ErrorLogs = errlogs
// 		}
// 	}

// 	if successPath != "" {
// 		rawSucc, err := os.ReadFile(successPath)
// 		if err != nil {
// 			return out, fmt.Errorf("read success file: %w", err)
// 		}
// 		if len(rawSucc) > 0 {
// 			var successLogs S
// 			if err := json.Unmarshal(rawSucc, &successLogs); err != nil {
// 				return out, fmt.Errorf("unmarshal success json: %w", err)
// 			}
// 			out.SuccessLogs = successLogs
// 		}
// 	}

// 	return out, nil
// }
