package main

import (
	"context"

	"github.com/georgysavva/scany/v2/pgxscan"
	"github.com/jackc/pgx/v5/pgxpool"
)

type tenant struct {
	ID   string `db:"id"`
	Name string `db:"name"`
}

func getTenant(ctx context.Context, appPool *pgxpool.Pool, tenantID string) (*tenant, error) {
	var tenant tenant

	err := pgxscan.Get(
		ctx, appPool, &tenant, "SELECT id, name FROM tenants WHERE id=$1::uuid;", tenantID)
	return &tenant, err
}

func copyTenant(ctx context.Context, destPool *pgxpool.Pool, tenant_ *tenant) error {
	sql := `
		INSERT INTO tenants (id, name) VALUES ($1, $2);
	`
	_, err := destPool.Exec(ctx, sql, tenant_.ID, tenant_.Name)
	return err
}
