package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"

	"github.com/georgysavva/scany/v2/pgxscan"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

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

type Table[T any] struct {
	spec[T]
	opts     opts
	appPool  *pgxpool.Pool // src db to fetch data from.
	destPool *pgxpool.Pool // destination db to send data to.

	// write out the error to file, so that they can be retried later.
	errsMux   sync.Mutex
	errorLogs *BatchErrorLog
	// write out the successful copies, this way we can use the hashes compare if the operation was full successful
	successMux  sync.Mutex
	successLogs *BatchSuccessLog
}

func (t *Table[T]) fetchBatch(ctx context.Context) ([]uuid.UUID, error) {
	var batch []uuid.UUID
	err := pgxscan.Select(ctx, t.appPool, &batch, t.batchQuery, t.opts.tenantID, t.opts.cutoffDate)
	if err != nil {
		return nil, fmt.Errorf("fetching batches: %w", err)
	}
	return append([]uuid.UUID{uuid.Nil}, batch...), nil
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

	hash, err := hashSlice(rows)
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

	log.Printf("[%s]: copied %d rows for batch %s", t.name, count, batchID)
	t.writeSuccess(batchID, batchSize, hash, cutoffDate)
	return nil
}

func (t *Table[T]) recordErr(batchID uuid.UUID, batchSize int, gErr error, stopOnFatal bool) error {
	kind := t.writeErr(batchID, batchSize, gErr)
	if stopOnFatal && kind == KindFatal {
		return gErr
	}
	return nil
}

func (t *Table[T]) dispatch(ctx context.Context, batches []uuid.UUID) error {
	group, gCtx := errgroup.WithContext(ctx)
	group.SetLimit(t.opts.workers)

	for _, batchID := range batches {
		if gCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			return t.runBatch(gCtx, batchID, t.opts.cutoffDate, t.opts.batchSize, true)
		})
	}
	return group.Wait()
}

func (t *Table[T]) Migrate(ctx context.Context) {
	batches, err := t.fetchBatch(ctx)
	if err != nil {
		log.Fatalf("[%s]: error fetching batch: %v", t.name, err)
	}

	if err := t.dispatch(ctx, batches); err != nil {
		log.Printf("[%s]: error dispatching batches: %v", t.name, err)
	}

	if t.errorLogs != nil && len(t.errorLogs.Data) > 0 {
		if err := writeToFile(t.errorsFileName(), t.errorLogs); err != nil {
			log.Fatalf("[%s]: error writing errors to file: %v", t.name, err)
		}
	}

	if t.successLogs != nil && len(t.successLogs.Data) > 0 {
		if err := writeToFile(t.successFileName(), t.successLogs); err != nil {
			log.Fatalf("[%s]: error writing successes to file: %v", t.name, err)
		}
	}
}

func (t *Table[T]) Retry(ctx context.Context) error {
	logs, err := readFile[BatchErrorLog, BatchSuccessLog](t.errorsFileName(), t.successFileName())
	if err != nil {
		return err
	}

	if err := t.dispatchRetries(ctx, logs.ErrorLogs); err != nil {
		return err
	}

	if t.successLogs != nil && len(t.successLogs.Data) > 0 {
		succeededIDs := make(map[uuid.UUID]struct{}, len(t.successLogs.Data))
		for _, s := range t.successLogs.Data {
			succeededIDs[s.BatchID] = struct{}{}
		}

		logs.SuccessLogs.Data = append(logs.SuccessLogs.Data, t.successLogs.Data...)
		if err := writeToFile(t.successFileName(), &logs.SuccessLogs); err != nil {
			log.Fatalf("[%s]: error writing success to file: %v", t.name, err)
		}

		remaining := logs.ErrorLogs.Data[:0]
		for _, e := range logs.ErrorLogs.Data {
			if _, ok := succeededIDs[e.BatchID]; !ok {
				remaining = append(remaining, e)
			}
		}
		logs.ErrorLogs.Data = remaining
	}

	if t.errorLogs != nil && len(t.errorLogs.Data) > 0 {
		logs.ErrorLogs.Data = append(logs.ErrorLogs.Data, t.errorLogs.Data...)
	}

	if err := writeToFile(t.errorsFileName(), &logs.ErrorLogs); err != nil {
		log.Fatalf("[%s]: error writing errors to file: %v", t.name, err)
	}
	return nil
}

func (t *Table[T]) dispatchRetries(ctx context.Context, prevErrLogs BatchErrorLog) error {
	group, gCtx := errgroup.WithContext(ctx)
	group.SetLimit(t.opts.workers)

	for _, errLog := range prevErrLogs.Data {
		if gCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			return t.runBatch(gCtx, errLog.BatchID, prevErrLogs.Metadata.CutoffDate, errLog.BatchSize, false)
		})
	}
	return group.Wait()
}

func (t *Table[T]) writeErr(batchID uuid.UUID, batchSize int, gErr error) Kind {
	t.errsMux.Lock()
	defer t.errsMux.Unlock()

	if t.errorLogs == nil {
		t.errorLogs = &BatchErrorLog{Metadata: batchMetadata{CutoffDate: t.opts.cutoffDate}}
	}
	errKind := classifyErr(gErr)
	t.errorLogs.Data = append(t.errorLogs.Data, errBatchLog{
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

func (t *Table[T]) errorsFileName() string {
	return fmt.Sprintf("%s_errors.json", t.name.toString())
}

func (t *Table[T]) successFileName() string {
	return fmt.Sprintf("%s_success.json", t.name.toString())
}

func (t *Table[T]) columnsToString() string {
	return strings.Join(t.columns, ",")
}

func (t *Table[T]) tableName() string {
	return t.name.toString()
}

func (t *Table[T]) hash(ctx context.Context, pool *pgxpool.Pool, batchIds []uuid.UUID) (map[uuid.UUID]string, error) {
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
			  AND id > cursor_id.id
			  AND created_at <= $3
			ORDER BY id ASC
			LIMIT $4
		) AS batch_rows
		GROUP BY cursor_id.id
	`, strings.Join(t.columns, ","), string(t.name))

	rows, err := pool.Query(ctx, query, batchIds, t.opts.tenantID, t.opts.cutoffDate, t.opts.batchSize)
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

func main() {
	appUrl, ironvaleUrl := os.Getenv("APP_DATABASE_URL"), os.Getenv("IRONVALE_DATABASE_URL")
	if appUrl == "" || ironvaleUrl == "" {
		log.Fatal("APP_DATABASE_URL or IRONVALE_DATABASE_URL is not set")
	}
	workers := flag.Int("workers", 4, "concurrent COPY workers (= pool connections)")
	cuttoffDate := flag.String("cuttoffDate", "2026-09-28 23:59:59", "cutoff datetime for retrieving data to be copied.")
	tenantID := flag.String("tenant-id", "", "UUID of the tenant to migrate")
	flag.Parse()

	if *tenantID == "" {
		log.Fatal("Missing required flag: tenant-id")
	}

	ctx := context.Background()
	appPool, err := getDbPool(ctx, appUrl, int32(*workers+1))
	if err != nil {
		log.Fatalf("Error occured while connecting to the app database: %v", err)
	}
	destPool, err := getDbPool(ctx, ironvaleUrl, int32(*workers+1))
	if err != nil {
		log.Fatalf("Error occured while connecting to the ironvale's database: %v", err)
	}

	defer appPool.Close()
	defer destPool.Close()

	if err = appPool.Ping(ctx); err != nil {
		log.Fatalf("Couldn't reach app database server", err)
	}

	if err = destPool.Ping(ctx); err != nil {
		log.Fatal("Couldn't reach ironvale's database server", err)
	}

	// copy tenant information first.
	tenant, err := getTenant(ctx, appPool, *tenantID)
	if err != nil {
		log.Fatalf("Error occured while fetching tenant: %v", err)
	}
	err = copyTenant(ctx, destPool, tenant)
	if err != nil {
		log.Fatalf("Error occured while copying tenant information to source database: %v", err)
	}

	// copy products
	productTable := ProductTable(tenant.ID, *workers, PRODUCTS_BATCH_SIZE, *cuttoffDate, appPool, destPool)
	err = productTable.Retry(ctx)
	if err != nil {
		log.Fatalf("Errors found in %s retry attempt, the errors are in %s", productTable.tableName(), productTable.errorsFileName())
	}
	productTable.Migrate(ctx)

	// copy machines
	machineTable := MachineTable(tenant.ID, *workers, MACHINE_BATCH_SIZE, *cuttoffDate, appPool, destPool)
	err = machineTable.Retry(ctx)
	if err != nil {
		log.Fatalf("Errors found in %s retry attempt, the errors are in %s", machineTable.tableName(), machineTable.errorsFileName())
	}
	machineTable.Migrate(ctx)

	// copy inspection results
	inspectionResultsTable := InspectionResultTable(tenant.ID, *workers, INSPECTION_RESULTS_BATCH_SIZE, *cuttoffDate, appPool, destPool)
	inspectionResultsTable.Retry(ctx)
	if err != nil {
		log.Fatalf("Errors found in %s retry attempt, the errors are in %s", inspectionResultsTable.tableName(), inspectionResultsTable.errorsFileName())
	}
	machineTable.Migrate(ctx)

}
