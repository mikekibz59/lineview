package main

import (
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type machine struct {
	TenantID    string    `db:"tenant_id" json:"tenant_Id"`
	ID          string    `db:"id" json:"db"`
	MachineCode string    `db:"machine_code" json:"machine_code"`
	Name        string    `db:"name" json:"name"`
	CreatedAt   time.Time `db:"created_at" json:"created_at"`
}

var MACHINE_BATCH_SIZE = 100
var machineColumns = []string{"tenant_id", "id", "machine_code", "name", "created_at"}

const machineFilter = `tenant_id = $1::uuid AND created_at <= $2`

func newMachineSpec() spec[machine] {
	cols := strings.Join(machineColumns, ", ")
	table := MACHINES_TABLE.toString()

	return spec[machine]{
		name:    MACHINES_TABLE,
		columns: machineColumns,
		batchQuery: fmt.Sprintf(`
			SELECT id FROM (
				SELECT id, row_number() OVER (ORDER BY id ASC) AS rn
				FROM %s
				WHERE %s
			) AS numbered
			WHERE (rn - 1) %% $3 = 0
			ORDER BY id ASC`, table, machineFilter),
		fetchQuery: fmt.Sprintf(`
			SELECT %s FROM %s
			WHERE %s AND id >= $3::uuid
			ORDER BY id ASC
			LIMIT $4`, cols, table, machineFilter),
		rowMapper: func(m machine) []any {
			return []any{
				m.TenantID,
				m.ID,
				m.MachineCode,
				m.Name,
				m.CreatedAt,
			}
		},
		timeColumn: "created_at",
	}
}

func MachineTable(tenantID string, workers, batchSize int, cutoffDate string, appPool, destPool *pgxpool.Pool) *Table[machine] {
	opts, err := LoadOpts(tenantID, workers, batchSize, cutoffDate)
	if err != nil {
		log.Fatalf("Error loading machine opts: %v", err)
	}

	return &Table[machine]{
		spec:     newMachineSpec(),
		opts:     opts,
		appPool:  appPool,
		destPool: destPool,
	}
}
