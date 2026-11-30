package main

import (
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type inspectionResult struct {
	TenantID    string    `db:"tenant_id" json:"tenant_id"`
	ID          string    `db:"id" json:"id"`
	MachineID   string    `db:"machine_id" json:"machine_id"`
	ProductID   string    `db:"product_id" json:"product_id"`
	Outcome     string    `db:"outcome" json:"outcome"`
	InspectedAt time.Time `db:"inspected_at" json:"inspected_at"`
}

var INSPECTION_RESULTS_BATCH_SIZE = 10_000
var inspectionResultColumns = []string{"tenant_id", "id", "machine_id", "product_id", "outcome", "inspected_at"}

const inspectionResultFilter = `tenant_id = $1::uuid AND inspected_at <= $2`

func newInspectionResultSpec() spec[inspectionResult] {
	cols := strings.Join(inspectionResultColumns, ", ")
	table := INSPECTION_RESULTS_TABLE.toString()

	return spec[inspectionResult]{
		name:    INSPECTION_RESULTS_TABLE,
		columns: inspectionResultColumns,
		batchQuery: fmt.Sprintf(`
			SELECT id FROM (
				SELECT id, row_number() OVER (ORDER BY id ASC) AS rn
				FROM %s
				WHERE %s
			) AS numbered
			WHERE (rn - 1) %% $3 = 0
			ORDER BY id ASC`, table, inspectionResultFilter),
		fetchQuery: fmt.Sprintf(`
			SELECT %s FROM %s
			WHERE %s AND id >= $3::uuid
			ORDER BY id ASC
			LIMIT $4`, cols, table, inspectionResultFilter),
		rowMapper: func(ir inspectionResult) []any {
			return []any{
				ir.TenantID,
				ir.ID,
				ir.MachineID,
				ir.ProductID,
				ir.Outcome,
				ir.InspectedAt,
			}
		},
		timeColumn: "inspected_at",
	}
}

func InspectionResultTable(tenantID string, workers, batchSize int, cutoffDate string, appPool, destPool *pgxpool.Pool) *Table[inspectionResult] {
	opts, err := LoadOpts(tenantID, workers, batchSize, cutoffDate)
	if err != nil {
		log.Fatalf("Error loading inspection result opts: %v", err)
	}

	return &Table[inspectionResult]{
		spec:     newInspectionResultSpec(),
		opts:     opts,
		appPool:  appPool,
		destPool: destPool,
	}
}
