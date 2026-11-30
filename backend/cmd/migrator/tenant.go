package main

import (
	"context"
	"time"

	"github.com/georgysavva/scany/v2/pgxscan"
	"github.com/jackc/pgx/v5/pgxpool"
)

type tenant struct {
	ID        string    `db:"id"`
	Name      string    `db:"name"`
	CreatedAt time.Time `db:"created_at"`
}

func getTenant(ctx context.Context, appPool *pgxpool.Pool, tenantID string) (*tenant, error) {
	var tenant tenant

	err := pgxscan.Get(
		ctx, appPool, &tenant, "SELECT id, name, created_at FROM tenants WHERE id=$1::uuid;", tenantID)
	return &tenant, err
}

func copyTenant(ctx context.Context, destPool *pgxpool.Pool, tenant_ *tenant) error {
	sql := `
		INSERT INTO tenants (id, name, created_at)
	 	VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE
		SET name = EXCLUDED.name;
	`
	_, err := destPool.Exec(ctx, sql, tenant_.ID, tenant_.Name, tenant_.CreatedAt)
	return err
}
