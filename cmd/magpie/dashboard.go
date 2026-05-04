package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/arbhalerao/magpie/ui"
)

type dashboard struct {
	nodes  []string
	client *http.Client

	mu   sync.Mutex
	last string
}

func newDashboard(nodes []string) *dashboard {
	return &dashboard{nodes: nodes, client: &http.Client{Timeout: 2 * time.Second}}
}

func (d *dashboard) routes(ui http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /", ui)
	mux.HandleFunc("GET /api/cluster", d.proxy)
	mux.HandleFunc("POST /api/nodes/{id}/chaos/{action}", d.proxy)
	return mux
}

func (d *dashboard) candidates() []string {
	var urls []string
	for _, base := range d.nodes {
		u, err := url.Parse(base)
		if err != nil {
			continue
		}
		ips, err := net.LookupHost(u.Hostname())
		if err != nil || net.ParseIP(u.Hostname()) != nil {
			urls = append(urls, base)
			continue
		}
		for _, ip := range ips {
			v := *u
			v.Host = net.JoinHostPort(ip, u.Port())
			urls = append(urls, v.String())
		}
	}

	d.mu.Lock()
	last := d.last
	d.mu.Unlock()
	for i, u := range urls {
		if u == last {
			urls[0], urls[i] = urls[i], urls[0]
			break
		}
	}
	return urls
}

func (d *dashboard) proxy(w http.ResponseWriter, r *http.Request) {
	for _, base := range d.candidates() {
		req, err := http.NewRequestWithContext(r.Context(), r.Method, base+r.URL.RequestURI(), nil)
		if err != nil {
			continue
		}
		resp, err := d.client.Do(req)
		if err != nil {
			continue
		}
		if resp.StatusCode >= 500 {
			resp.Body.Close()
			continue
		}

		d.mu.Lock()
		d.last = base
		d.mu.Unlock()

		if ct := resp.Header.Get("Content-Type"); ct != "" {
			w.Header().Set("Content-Type", ct)
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
		resp.Body.Close()
		return
	}
	http.Error(w, "no node is answering", http.StatusBadGateway)
}

func runDashboard(log *slog.Logger, httpAddr string, nodes []string) error {
	srv := &http.Server{Addr: httpAddr, Handler: newDashboard(nodes).routes(ui.Handler()), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
		}
	}()
	log.Info("dashboard started", "addr", httpAddr, "nodes", nodes)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	shutdown, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}
