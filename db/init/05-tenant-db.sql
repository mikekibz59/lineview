CREATE TABLE auth.tenant_databases (
    tenant_id uuid NOT NULL UNIQUE REFERENCES public.tenants(id),
    id uuid NOT NULL DEFAULT uuidv7(),
    db_key text NOT NULL CHECK (db_key <> ''),
    PRIMARY KEY (id)
);
GRANT SELECT ON auth.tenant_databases TO lineview_auth;
