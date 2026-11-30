package main

import (
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type product struct {
	TenantID  string    `db:"tenant_id" json:"tenant_id"`
	ID        string    `db:"id" json:"id"`
	SKU       string    `db:"sku" json:"sku"`
	Name      string    `db:"name" json:"name"`
	UnitCost  float64   `db:"unit_cost" json:"unit_cost"`
	Currency  string    `db:"currency" json:"currency"`
	CreatedAt time.Time `db:"created_at" json:"created_at"`
}

var PRODUCTS_BATCH_SIZE = 100
var productColumns = []string{"tenant_id", "id", "sku", "name", "unit_cost", "currency", "created_at"}

const productFilter = `tenant_id = $1::uuid AND created_at <= $2`

func newProductSpec() spec[product] {
	cols := strings.Join(productColumns, ", ")
	table := PRODUCTS_TABLE.toString()

	return spec[product]{
		name:    PRODUCTS_TABLE,
		columns: productColumns,
		batchQuery: fmt.Sprintf(`
			SELECT id FROM (
				SELECT id, row_number() OVER (ORDER BY id ASC) AS rn
				FROM %s
				WHERE %s
			) AS numbered
			WHERE (rn - 1) %% $3 = 0
			ORDER BY id ASC`, table, productFilter),
		fetchQuery: fmt.Sprintf(`
			SELECT %s FROM %s
			WHERE %s AND id >= $3::uuid
			ORDER BY id ASC
			LIMIT $4`, cols, table, productFilter),
		rowMapper: func(p product) []any {
			return []any{
				p.TenantID,
				p.ID,
				p.SKU,
				p.Name,
				p.UnitCost,
				p.Currency,
				p.CreatedAt,
			}
		},
		timeColumn: "created_at",
	}
}

func ProductTable(tenantID string, workers, batchSize int, cutoffDate string, appPool, destPool *pgxpool.Pool) *Table[product] {
	opts, err := LoadOpts(tenantID, workers, batchSize, cutoffDate)
	if err != nil {
		log.Fatalf("Error loading product opts: %v", err)
	}

	return &Table[product]{
		spec:     newProductSpec(),
		opts:     opts,
		appPool:  appPool,
		destPool: destPool,
	}
}
