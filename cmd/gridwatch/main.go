// Command gridwatch runs the telemetry ingest, diagnostics pipeline, and API.
//
//	gridwatch -ingest :7500 -http :8080 -shards 8
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/likithkancharlapalli/gridwatch/internal/alerts"
	"github.com/likithkancharlapalli/gridwatch/internal/api"
	"github.com/likithkancharlapalli/gridwatch/internal/ingest"
	"github.com/likithkancharlapalli/gridwatch/internal/pipeline"
	"github.com/likithkancharlapalli/gridwatch/internal/store"
)

func main() {
	ingestAddr := flag.String("ingest", ":7500", "TCP address for device telemetry")
	httpAddr := flag.String("http", ":8080", "HTTP address for the API")
	shards := flag.Int("shards", runtime.GOMAXPROCS(0), "worker/lock shards")
	ringSize := flag.Int("ring", 1024, "points retained per device metric")
	queueDepth := flag.Int("queue", 4096, "pipeline queue depth per shard")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st := store.New(*shards, *ringSize)
	am := alerts.NewManager(alerts.Config{})
	pipe := pipeline.New(st, am, *queueDepth)
	pipe.Start(ctx)

	ing := ingest.NewServer(pipe, log)
	addr, err := ing.Listen(*ingestAddr)
	if err != nil {
		log.Error("ingest listen failed", "err", err)
		os.Exit(1)
	}
	go func() {
		if err := ing.Serve(ctx); err != nil {
			log.Error("ingest serve failed", "err", err)
			stop()
		}
	}()

	apiSrv := api.NewServer(st, am, pipe, &ing.Stats)
	httpServer := &http.Server{
		Addr:              *httpAddr,
		Handler:           apiSrv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Info("gridwatch up", "ingest", addr.String(), "http", *httpAddr, "shards", *shards)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http serve failed", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
	pipe.Wait() // workers drain accepted frames before exit
	log.Info("bye")
}
