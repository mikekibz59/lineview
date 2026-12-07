package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Server struct {
	appPool   *pgxpool.Pool // shared database
	authPool  *pgxpool.Pool
	dedicated map[string]*pgxpool.Pool // db_key -> dedicated database (e.g "Ironvale")
	mode      TenantMode
	log       *slog.Logger
}

func newPool(ctx context.Context, url string, maxConns int32, name string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	cfg.ConnConfig.RuntimeParams["application_name"] = "lineview-api" + name
	return pgxpool.NewWithConfig(ctx, cfg)
}

// poolFor picks the app pool for a session: the shared database unless the tenant
// is mapped (auth.tenant_databases) to a dedicated one. An unkown key fails
// closed, so a missing pool never falls backs to stale rows in the shared database.
func (s *Server) poolFor(sess Session) (*pgxpool.Pool, bool) {
	if sess.DB == "" || sess.DB == "shared" {
		return s.appPool, true
	}
	p, ok := s.dedicated[sess.DB]
	return p, ok
}

// healthz deliberately checks only the shared and auth pools. If a dedicated
// database is down, failing readiness would pull every API pod and take the
// other tenants offline too, which is coupling this routing removes.
func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.appPool.Ping(ctx); err != nil {
		http.Error(w, "app db down", http.StatusServiceUnavailable)
		return
	}

	if err := s.authPool.Ping(ctx); err != nil {
		http.Error(w, "auth db down", http.StatusServiceUnavailable)
		return
	}

	w.Write([]byte("ok"))
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := loadConfig()
	if err != nil {
		log.Error("config", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	appPool, err := newPool(ctx, cfg.AppURL, cfg.AppMaxConns, "app")
	if err != nil {
		log.Error("app pool", "err", err)
		os.Exit(1)
	}
	defer appPool.Close()

	authPool, err := newPool(ctx, cfg.AuthURL, cfg.AuthMaxConns, "auth")
	if err != nil {
		log.Error("auth pool", "err", err)
		os.Exit(1)
	}
	defer authPool.Close()

	// one pool per dedicated database; each has its own connection limit, so a
	// heavy tenant can only exhaust its own pool.
	dedicated := make(map[string]*pgxpool.Pool, len(cfg.DedicatedURLs))
	for key, url := range cfg.DedicatedURLs {
		p, err := newPool(ctx, url, cfg.AppMaxConns, "app-"+key)
		if err != nil {
			log.Error("dedicated pool", "db", key, "err", err)
			os.Exit(1)
		}
		defer p.Close()
		dedicated[key] = p
		log.Info("dedicated database", "db", key)
	}

	s := Server{appPool: appPool, authPool: authPool, dedicated: dedicated, mode: cfg.Mode, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.Handle("GET /api/defect-rate/products", s.requireSession(http.HandlerFunc(s.defectRateByProduct)))

	srv := &http.Server{Addr: cfg.ListenAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone) // without this, main blocks forever after SIGTERM
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Info("listening", "addr", cfg.ListenAddr, "tenant_mode", cfg.Mode)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("server", "err", err)
		os.Exit(1)
	}
	<-shutdownDone
}
