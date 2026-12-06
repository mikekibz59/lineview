package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/georgysavva/scany/v2/pgxscan"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

// resultDir is where the *_errors.json and *_success.json files live.
// Set in run() form MIGRATION_RESULT_FOLDER
var resultDir = "."

type TableNameIdentifier string

func (ti TableNameIdentifier) toString() string {
	return string(ti)
}

const (
	PRODUCTS_TABLE           TableNameIdentifier = "products"
	MACHINES_TABLE           TableNameIdentifier = "machines"
	INSPECTION_RESULTS_TABLE TableNameIdentifier = "inspection_results"
	TENANTS_TABLE            TableNameIdentifier = "tenants"
)

type batchMetadata struct {
	CutoffDate string `json:"cutoff_date"`
}
type successBatchLog struct {
	BatchID   uuid.UUID `json:"batch_id"`
	BatchSize int       `json:"batch_size"`
	Hash      string    `json:"hash"`
}

type BatchSuccessLog struct {
	Metadata batchMetadata     `json:"metadata"`
	Data     []successBatchLog `json:"data"`
}

type errBatchLog struct {
	Kind      Kind      `json:"kind"`
	BatchID   uuid.UUID `json:"batch_id"`
	BatchSize int       `json:"batch_size"`
	ErrStr    string    `json:"err_str"`
}

type BatchErrorLog struct {
	Metadata batchMetadata `json:"metadata"`
	Data     []errBatchLog `json:"data"`
}

type spec[T any] struct {
	name                   TableNameIdentifier
	columns                []string
	timeColumn             string // column the cutoff date applies to (created_at, inspected_at, ...)
	batchQuery, fetchQuery string
	rowMapper              func(T) []any
}

type opts struct {
	workers    int
	tenantID   uuid.UUID
	cutoffDate string
	batchSize  int
}

func LoadOpts(tenantID string, workers, batchSize int, cutoffDate string) (opts, error) {
	id, err := uuid.Parse(tenantID)
	if err != nil {
		return opts{}, err
	}
	return opts{tenantID: id, workers: workers, batchSize: batchSize, cutoffDate: cutoffDate}, nil
}

type runner interface {
	Run(ctx context.Context) error
	Verify(ctx context.Context) error
	tableName() string
}

type Table[T any] struct {
	spec[T]
	opts     opts
	appPool  *pgxpool.Pool // src db to fetch data from.
	destPool *pgxpool.Pool // destination db to send data to.

	// failed batches, written out so they can be retried later.
	errsMux sync.Mutex
	errLogs *BatchErrorLog

	// successful copies; the hashes let us verify the copy later.
	successMux  sync.Mutex
	successLogs *BatchSuccessLog

	prog progress
}

// -------------------------------------flow--------------------------------------------------
//
// Run decides what to do based on what a previous run left behind:
//  - errors file exists -> retry only the failed batches
//  - success file exists -> already migrated, skip
//  - neither -> fresh migration

func (t *Table[T]) Run(ctx context.Context) error {
	switch {
	case fileExists(t.errorsPath()):
		log.Printf("[%s] found %s, retrying failed batches only", t.name, t.errorsPath())
		return t.Retry(ctx)
	case fileExists(t.successPath()):
		log.Printf("[%s] already migrated (%s exists), skipping", t.name, t.successPath())
		return nil
	default:
		return t.Migrate(ctx)
	}
}

// Should only be ran after, all migrations have happen.
// If no errors is return, then them migration was successful.
func (t *Table[T]) Verify(ctx context.Context) error {
	if fileExists(t.errorsPath()) {
		return fmt.Errorf("[%s]: Please address errors in %s before verifying migration", t.tableName(), t.errorsPath())
	}

	successLogs, err := loadJSON[BatchSuccessLog](t.successPath())
	if err != nil {
		return fmt.Errorf("[%s]: Couldn't load success file: %w", err)
	}
	cutoff := successLogs.Metadata.CutoffDate
	maxLimit := 0
	srcBatchMap := make(map[uuid.UUID]string)
	var batchIds []uuid.UUID
	for _, batch := range successLogs.Data {
		batchIds = append(batchIds, batch.BatchID)
		maxLimit = max(maxLimit, batch.BatchSize)
		srcBatchMap[batch.BatchID] = batch.Hash
	}

	destHashMap, err := t.hash(ctx, t.destPool, batchIds, cutoff, maxLimit)
	if err != nil {
		return fmt.Errorf("[%s]: Error occured while hash destination batches for verification: %w", t.tableName(), err)
	}
	problems := []string{}
	for _, b := range successLogs.Data {
		destHash, ok := destHashMap[b.BatchID]
		switch {
		case !ok:
			problems = append(problems, fmt.Sprintf("batch %s: no rows on destination", b.BatchID))
		case destHash != b.Hash:
			problems = append(problems, fmt.Sprintf("batch %s: hash mismatch (src %s, dest %s)", b.BatchID, b.Hash, destHash))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("[%s] %d batches failed verification:\n%s", t.tableName(), len(problems), strings.Join(problems, "\n"))
	}
	return nil
}

func (t *Table[T]) fetchBatch(ctx context.Context) ([]uuid.UUID, error) {
	var batch []uuid.UUID
	err := pgxscan.Select(ctx, t.appPool, &batch, t.batchQuery, t.opts.tenantID, t.opts.cutoffDate, t.opts.batchSize)
	if err != nil {
		return nil, fmt.Errorf("fetching batches: %w", err)
	}

	return batch, nil
}

func (t *Table[T]) runBatch(
	ctx context.Context,
	batchID uuid.UUID,
	cutoffDate string,
	batchSize int,
	stopOnFatal bool,
) error {
	var rows []T
	if err := pgxscan.Select(ctx, t.appPool, &rows, t.fetchQuery, t.opts.tenantID, cutoffDate, batchID, batchSize); err != nil {
		return t.recordErr(batchID, batchSize, err, stopOnFatal)
	}

	// the last cursor can point at the final row, leaving nothing after it.
	if len(rows) == 0 {
		t.prog.done.Add(1)
		return nil
	}

	hashMap, err := t.hash(ctx, t.appPool, []uuid.UUID{batchID}, t.opts.cutoffDate, t.opts.batchSize)
	if err != nil {
		return t.recordErr(batchID, batchSize, err, stopOnFatal)
	}

	count, err := t.destPool.CopyFrom(
		ctx,
		pgx.Identifier{"public", string(t.name)},
		t.columns,
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			return t.rowMapper(rows[i]), nil
		}),
	)
	if err != nil {
		return t.recordErr(batchID, batchSize, err, stopOnFatal)
	}

	t.prog.rows.Add(count)
	t.prog.done.Add(1)
	t.writeSuccess(batchID, len(rows), hashMap[batchID], cutoffDate)
	return nil
}

func (t *Table[T]) recordErr(batchID uuid.UUID, batchSize int, gErr error, stopOnFatal bool) error {
	kind := t.writeErr(batchID, batchSize, gErr)
	t.prog.failed.Add(1)
	log.Printf("[%s] batch %s failed: %v\n", t.name, batchID, gErr)
	if stopOnFatal && kind == KindFatal {
		return gErr
	}
	return nil
}

func (t *Table[T]) recordSkipped(ids []uuid.UUID, batchSize int) {
	t.errsMux.Lock()
	defer t.errsMux.Unlock()

	if t.errLogs == nil {
		t.errLogs = &BatchErrorLog{Metadata: batchMetadata{CutoffDate: t.opts.cutoffDate}}
	}

	for _, id := range ids {
		t.errLogs.Data = append(t.errLogs.Data, errBatchLog{
			BatchID:   id,
			BatchSize: batchSize,
			ErrStr:    "not attempted: run aborted",
		})
	}
	t.prog.failed.Add(int64(len(ids)))
}

func (t *Table[T]) dispatch(ctx context.Context, batches []uuid.UUID) error {
	group, gCtx := errgroup.WithContext(ctx)
	group.SetLimit(t.opts.workers)

	for i, batchID := range batches {
		if gCtx.Err() != nil {
			t.recordSkipped(batches[i:], t.opts.batchSize)
			break
		}
		group.Go(func() error {
			return t.runBatch(gCtx, batchID, t.opts.cutoffDate, t.opts.batchSize, true)
		})
	}
	return group.Wait()
}

func (t *Table[T]) Migrate(ctx context.Context) error {
	batches, err := t.fetchBatch(ctx)
	if err != nil {
		return fmt.Errorf("[%s] %w", t.name, err)
	}

	t.prog.begin(t.name.toString(), len(batches))
	stop := t.prog.watch(progressInterval)
	dispatchErr := t.dispatch(ctx, batches)
	stop()

	if t.successLogs != nil && len(t.successLogs.Data) > 0 {
		if err := writeJSONAtomic(t.successPath(), t.successLogs); err != nil {
			return fmt.Errorf("[%s] writing %s: %w", t.name.toString(), t.successPath(), err)
		}
	}

	if t.errLogs != nil && len(t.errLogs.Data) > 0 {
		if err := writeJSONAtomic(t.errorsPath(), t.errLogs); err != nil {
			return fmt.Errorf("[%s] writing %s: %w", t.name.toString(), t.errorsPath(), err)
		}
	}

	if dispatchErr != nil {
		return fmt.Errorf("[%s] aborted on fatal error: %w (detail in %s)", t.name.toString(), dispatchErr, t.errorsPath())
	}
	if t.errLogs != nil && len(t.errLogs.Data) > 0 {
		return fmt.Errorf("[%s] %d batches failed, see %s", t.name.toString(), len(t.errLogs.Data), t.errorsPath())
	}

	return nil
}

func (t *Table[T]) Retry(ctx context.Context) error {
	prevErrs, err := loadJSON[BatchErrorLog](t.errorsPath())
	if err != nil {
		return fmt.Errorf("[%s] reading %s: %w", t.name.toString(), t.errorsPath(), err)
	}

	if len(prevErrs.Data) == 0 {
		removeIfExists(t.errorsPath())
		return nil
	}

	prevSucc, err := loadJSON[BatchSuccessLog](t.successPath())
	if err != nil {
		return fmt.Errorf("[%s] reading %s: %w", t.name, t.successPath(), err)
	}

	// Retries must use the cutoff of the original run, or the batches differ.
	if c := prevErrs.Metadata.CutoffDate; c != "" && c != t.opts.cutoffDate {
		log.Printf("[%s] using cutoff %q from the previous run (flag says %q)", t.name, c, t.opts.cutoffDate)
		t.opts.cutoffDate = c
	}

	t.prog.begin(t.name.toString(), len(prevErrs.Data))
	stop := t.prog.watch(progressInterval)
	dispatchErr := t.dispatchRetries(ctx, prevErrs.Data)
	stop()

	succeeded := map[uuid.UUID]struct{}{}
	if t.successLogs != nil {
		for _, s := range t.successLogs.Data {
			succeeded[s.BatchID] = struct{}{}
		}
	}
	failedNow := map[uuid.UUID]errBatchLog{}
	if t.errLogs != nil {
		for _, e := range t.errLogs.Data {
			failedNow[e.BatchID] = e
		}
	}

	// Keep every old entry that didn't succeed; a batch that failed again
	// gets its newest error instead of a duplicate entry
	remaining := make([]errBatchLog, 0, len(prevErrs.Data))
	for _, e := range prevErrs.Data {
		if _, ok := succeeded[e.BatchID]; ok {
			continue
		}
		if ne, ok := failedNow[e.BatchID]; ok {
			remaining = append(remaining, ne)
			continue
		}
		remaining = append(remaining, e)
	}

	if t.successLogs != nil && len(t.successLogs.Data) > 0 {
		if prevSucc.Metadata.CutoffDate == "" {
			prevSucc.Metadata = batchMetadata{CutoffDate: t.opts.cutoffDate}
		}
		prevSucc.Data = append(prevSucc.Data, t.successLogs.Data...)
		if err := writeJSONAtomic(t.successPath(), &prevSucc); err != nil {
			return fmt.Errorf("[%s] writing %s: %w", t.name, t.successPath(), err)
		}
	}

	if len(remaining) == 0 {
		removeIfExists(t.errorsPath())
	} else {
		prevErrs.Data = remaining
		if err := writeJSONAtomic(t.errorsPath(), &prevErrs); err != nil {
			return fmt.Errorf("[%s] writing %s: %w", t.name, t.errorsPath(), err)
		}
	}

	if dispatchErr != nil {
		return fmt.Errorf("[%s] retry aborted: %w", t.name, dispatchErr)
	}

	if len(remaining) > 0 {
		return fmt.Errorf("[%s] %d batches still failing, see %s", t.name, len(remaining), t.errorsPath())
	}

	return nil
}

func (t *Table[T]) dispatchRetries(ctx context.Context, errs []errBatchLog) error {
	group, gCtx := errgroup.WithContext(ctx)
	group.SetLimit(t.opts.workers)

	for _, e := range errs {
		if gCtx.Err() != nil {
			break // untouched entries stay in errors file
		}
		group.Go(func() error {
			return t.runBatch(gCtx, e.BatchID, t.opts.cutoffDate, e.BatchSize, false)
		})
	}
	return group.Wait()
}

// ------------------------- logs -----------------------------------------------------
func (t *Table[T]) writeErr(batchID uuid.UUID, batchSize int, gErr error) Kind {
	t.errsMux.Lock()
	defer t.errsMux.Unlock()

	if t.errLogs == nil {
		t.errLogs = &BatchErrorLog{Metadata: batchMetadata{CutoffDate: t.opts.cutoffDate}}
	}
	errKind := classifyErr(gErr)
	t.errLogs.Data = append(t.errLogs.Data, errBatchLog{
		Kind:      errKind,
		BatchID:   batchID,
		BatchSize: batchSize,
		ErrStr:    gErr.Error(),
	})

	return errKind
}

func (t *Table[T]) writeSuccess(batchID uuid.UUID, batchSize int, hash, cutoffDate string) {
	t.successMux.Lock()
	defer t.successMux.Unlock()

	if t.successLogs == nil {
		t.successLogs = &BatchSuccessLog{Metadata: batchMetadata{CutoffDate: cutoffDate}}
	}

	t.successLogs.Data = append(t.successLogs.Data, successBatchLog{
		BatchID:   batchID,
		BatchSize: batchSize,
		Hash:      hash,
	})
}

func (t *Table[T]) errorsPath() string {
	return filepath.Join(resultDir, fmt.Sprintf("%s_errors.json", t.name.toString()))
}

func (t *Table[T]) successPath() string {
	return filepath.Join(resultDir, fmt.Sprintf("%s_success.json", t.name.toString()))
}

func (t *Table[T]) columnsToString() string {
	return strings.Join(t.columns, ",")
}

func (t *Table[T]) tableName() string {
	return t.name.toString()
}

// hash computes per-batch
func (t *Table[T]) hash(ctx context.Context, pool *pgxpool.Pool, batchIds []uuid.UUID, cutoffDate string, batchSize int) (map[uuid.UUID]string, error) {
	type BatchHash struct {
		BatchID uuid.UUID
		Hash    string
	}

	query := fmt.Sprintf(`
		SELECT
			cursor_id.id AS batch_id,
			COALESCE(
				encode(sha256(convert_to(string_agg(batch_rows.row_text, '|' ORDER BY batch_rows.id ASC), 'UTF8')), 'hex'),
				''
			) AS hash
		FROM unnest($1::uuid[]) AS cursor_id(id)
		CROSS JOIN LATERAL (
			SELECT id, (%s)::text AS row_text
			FROM %s
			WHERE tenant_id = $2
			 AND id >= cursor_id.id
			 AND %s <= $3
			ORDER BY id ASC
			LIMIT $4
		) AS batch_rows
		GROUP BY cursor_id.id
	`, t.columnsToString(), t.tableName(), t.timeColumn)

	rows, err := pool.Query(ctx, query, batchIds, t.opts.tenantID, cutoffDate, batchSize)
	if err != nil {
		return nil, fmt.Errorf("query batch hashes: %w", err)
	}
	defer rows.Close()

	hashes := make(map[uuid.UUID]string, len(batchIds))
	for rows.Next() {
		var bh BatchHash
		if err := rows.Scan(&bh.BatchID, &bh.Hash); err != nil {
			return nil, fmt.Errorf("scan batch hash: %w", err)
		}
		hashes[bh.BatchID] = bh.Hash
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate batch hashes: %w", err)
	}
	return hashes, nil
}

func run() error {
	appURL, destURL := os.Getenv("APP_DATABASE_URL"), os.Getenv("DEST_DATABASE_URL")
	if appURL == "" || destURL == "" {
		return errors.New("APP_DATABASE_URL and DEST_DATABASE_URL must be set")
	}

	workers := flag.Int("workers", 4, "concurrent COPY workers (= pool connections")
	cutoffDate := flag.String("cutoff-date", "2026-09-28 23:59:59", "cutoff datetime for retrieving data to be copied")
	tenantID := flag.String("tenant-id", os.Getenv("TENANT_ID"), "UUID of the tenant to migrate (or set TENANT_ID")
	verify := flag.Bool("verify", false, "verify batch hashes against expected values")
	flag.Parse()

	if *tenantID == "" {
		return errors.New("missing tenant: pass -tenant-id or set TENANT_ID")
	}
	if dir := os.Getenv("MIGRATION_RESULT_FOLDER"); dir != "" {
		resultDir = dir
	}
	if err := os.MkdirAll(resultDir, 0o755); err != nil {
		return fmt.Errorf("creating result folder %s: %w", resultDir, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	appPool, err := getDbPool(ctx, appURL, int32(*workers+1))
	if err != nil {
		return fmt.Errorf("connecting to the app database: %w", err)
	}
	defer appPool.Close()

	destPool, err := getDbPool(ctx, destURL, int32(*workers+1))
	if err != nil {
		return fmt.Errorf("connecting to destination database: %w", err)
	}
	defer destPool.Close()

	if err = appPool.Ping(ctx); err != nil {
		return fmt.Errorf("couldn't reach app database server: %w", err)
	}

	if err = destPool.Ping(ctx); err != nil {
		return fmt.Errorf("couldn't reach destination database server: %w", err)
	}

	log.Printf("connected to both databases; results go to %s", resultDir)

	// tenant first: every other table references it.
	log.Printf("copying tenant %s", *tenantID)
	tenant, err := getTenant(ctx, appPool, *tenantID)
	if err != nil {
		return fmt.Errorf("fetching tenant: %w", err)
	}

	if err = copyTenant(ctx, destPool, tenant); err != nil {
		return fmt.Errorf("copying tenant to destination database: %w", err)
	}

	tables := []runner{
		ProductTable(tenant.ID, *workers, PRODUCTS_BATCH_SIZE, *cutoffDate, appPool, destPool),
		MachineTable(tenant.ID, *workers, MACHINE_BATCH_SIZE, *cutoffDate, appPool, destPool),
		InspectionResultTable(tenant.ID, *workers, INSPECTION_RESULTS_BATCH_SIZE, *cutoffDate, appPool, destPool),
	}

	if *verify {
		start := time.Now()
		for i, tb := range tables {
			tableStart := time.Now()
			log.Printf("=== verifying table %d/%d: %s (tenant %s, cutoff %s) ===",
				i+1, len(tables), tb.tableName(), *tenantID, *cutoffDate)
			if err := tb.Verify(ctx); err != nil {
				return fmt.Errorf("verification failed on %s after %s: %w",
					tb.tableName(), time.Since(tableStart).Round(time.Millisecond), err)
			}
			log.Printf("[%s] verified OK in %s", tb.tableName(), time.Since(tableStart).Round(time.Millisecond))
		}
		log.Printf("migration verified: all %d tables match the source hashes (took %s)",
			len(tables), time.Since(start).Round(time.Millisecond))
	} else {
		for i, tb := range tables {
			log.Printf("=== table %d/%d: %s ===", i+1, len(tables), tb.tableName())
			if err := tb.Run(ctx); err != nil {
				return err
			}
		}
		log.Printf("migration finished: all %d tables copied", len(tables))
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
