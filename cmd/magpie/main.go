package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/arbhalerao/magpie/swim"
	"github.com/arbhalerao/magpie/transport"
)

func main() {
	var (
		id        = flag.String("id", "", "node id (default: n<number> from the docker container name, else the hostname)")
		bind      = flag.String("bind", ":7946", "udp address to listen on")
		advertise = flag.String("advertise", "", "address other nodes use to reach this one (default: this host's ip)")
		join      = flag.String("join", "", "comma-separated seed addresses")
		httpAddr  = flag.String("http", ":8080", "http address for the api")
		probe     = flag.Duration("probe-interval", time.Second, "time between probes")
		syncEvery = flag.Duration("sync-interval", 30*time.Second, "time between full-state syncs")
		chaos     = flag.Bool("chaos", false, "allow crashing, isolating and dropping packets through the api")
		dashboard = flag.String("dashboard", "", "run only the ui, backed by these comma-separated node urls (hostnames are expanded to every address)")
	)
	flag.Parse()

	if *dashboard != "" {
		log := slog.New(slog.NewTextHandler(os.Stdout, nil)).With("node", "dashboard")
		if err := runDashboard(log, *httpAddr, strings.Split(*dashboard, ",")); err != nil {
			log.Error("exiting", "err", err)
			os.Exit(1)
		}
		return
	}

	if *advertise == "" {
		var err error
		if *advertise, err = defaultAdvertise(*bind); err != nil {
			slog.Error("exiting", "err", err)
			os.Exit(1)
		}
	}
	if *id == "" {
		*id = defaultID(*advertise)
	}

	log := slog.New(slog.NewTextHandler(os.Stdout, nil)).With("node", *id)
	if err := run(log, *id, *bind, *advertise, *join, *httpAddr, *probe, *syncEvery, *chaos); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, id, bind, advertise, join, httpAddr string, probe, syncEvery time.Duration, chaos bool) error {
	udp, err := transport.ListenUDP(bind, advertise)
	if err != nil {
		return err
	}
	var tr transport.Transport = udp
	var faults *transport.Faulty
	if chaos {
		faults = transport.NewFaulty(udp)
		tr = faults
	}

	cfg := swim.DefaultConfig(id)
	cfg.ProbeInterval = probe
	cfg.ProbeTimeout = probe / 2
	cfg.SyncInterval = syncEvery
	node := swim.New(cfg, tr)
	node.Start()
	log.Info("started", "addr", advertise)

	events := newEventLog(100)
	go func() {
		for e := range node.Events() {
			events.add(e)
			log.Info(e.Event.String(), "member", e.Member.ID, "incarnation", e.Member.Incarnation, "addr", e.Member.Addr)
		}
	}()

	if join != "" {
		go joinLoop(log, node, strings.Split(join, ","), advertise)
	}

	api := &server{
		id:      id,
		node:    node,
		faults:  faults,
		events:  events,
		peerURL: peerURLFor(httpAddr),
		client:  &http.Client{Timeout: 2 * time.Second},
		exit:    os.Exit,
	}
	srv := &http.Server{Addr: httpAddr, Handler: api.routes(uiHandler()), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	log.Info("leaving")
	node.Leave(3 * probe)
	shutdown, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}

func joinLoop(log *slog.Logger, node *swim.Node, seeds []string, self string) {
	for {
		addrs := expandSeeds(seeds, self)
		err := node.Join(addrs, 5*time.Second)
		if err == nil {
			log.Info("joined", "seeds", addrs)
			return
		}
		log.Warn("join failed, retrying", "seeds", addrs, "err", err)
	}
}

func expandSeeds(seeds []string, self string) []string {
	var out []string
	for _, s := range seeds {
		host, port, err := net.SplitHostPort(s)
		if err != nil {
			continue
		}
		ips, err := net.LookupHost(host)
		if err != nil {
			out = append(out, s)
			continue
		}
		for _, ip := range ips {
			if addr := net.JoinHostPort(ip, port); addr != self {
				out = append(out, addr)
			}
		}
	}
	return out
}

var composeName = regexp.MustCompile(`^[^.]+-[^.]+-(\d+)$`)

func defaultID(advertise string) string {
	if host, _, err := net.SplitHostPort(advertise); err == nil {
		names, _ := net.LookupAddr(host)
		for _, name := range names {
			label, _, _ := strings.Cut(name, ".")
			if m := composeName.FindStringSubmatch(label); m != nil {
				return "n" + m[1]
			}
		}
	}
	host, _ := os.Hostname()
	return host
}

func defaultAdvertise(bind string) (string, error) {
	host, port, err := net.SplitHostPort(bind)
	if err != nil {
		return "", err
	}
	if host != "" && host != "0.0.0.0" && host != "::" {
		return bind, nil
	}
	name, err := os.Hostname()
	if err != nil {
		return "", err
	}
	ips, err := net.LookupIP(name)
	if err != nil {
		return "", fmt.Errorf("finding an address to advertise: %w", err)
	}
	for _, ip := range ips {
		if ip.To4() != nil && !ip.IsLoopback() {
			return net.JoinHostPort(ip.String(), port), nil
		}
	}
	if len(ips) > 0 {
		return net.JoinHostPort(ips[0].String(), port), nil
	}
	return "", fmt.Errorf("no address found for %s, set -advertise", name)
}
