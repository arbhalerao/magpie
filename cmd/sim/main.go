package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/arbhalerao/magpie/sim"
)

func main() {
	var (
		exp        = flag.String("exp", "all", "which experiment to run: fp, scale, heartbeat or all")
		out        = flag.String("out", "results", "directory for the csv files")
		seeds      = flag.Int("seeds", 5, "runs per setting")
		fpNodes    = flag.Int("fp-nodes", 50, "cluster size for the false positive experiment")
		fpDuration = flag.Duration("fp-duration", 30*time.Second, "how long each false positive run lasts")
		losses     = flag.String("losses", "0,0.02,0.05,0.10,0.15,0.20", "packet loss rates for the false positive experiment")
		sizes      = flag.String("sizes", "10,25,50,100,250,500,1000", "cluster sizes for the scale experiment")
		window     = flag.Duration("window", 10*time.Second, "how long to count messages in a healthy cluster")
		hbSizes    = flag.String("hb-sizes", "10,25,50,100,250", "cluster sizes for measuring heartbeat traffic")
		period     = flag.Duration("period", 200*time.Millisecond, "protocol period (probe interval)")
		timeout    = flag.Duration("probe-timeout", 80*time.Millisecond, "how long to wait for a direct ack")
	)
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := os.MkdirAll(*out, 0o755); err != nil {
		log.Error("creating output dir", "err", err)
		os.Exit(1)
	}

	p := sim.DefaultParams()
	p.Period = *period
	p.Timeout = *timeout
	run := func(name string, f func() error) {
		if *exp != "all" && *exp != name {
			return
		}
		start := time.Now()
		if err := f(); err != nil {
			log.Error("experiment failed", "exp", name, "err", err)
			os.Exit(1)
		}
		log.Info("experiment done", "exp", name, "took", time.Since(start).Round(time.Second))
	}

	run("fp", func() error {
		w, close, err := csvFile(filepath.Join(*out, "false_positives.csv"),
			"variant", "nodes", "loss", "seed", "seconds", "verdicts", "per_node_minute")
		if err != nil {
			return err
		}
		defer close()
		for _, loss := range floats(*losses) {
			for _, v := range []string{sim.VariantSuspicion, sim.VariantNoSuspicion, sim.VariantHeartbeat} {
				for s := 1; s <= *seeds; s++ {
					r, err := sim.FalsePositives(p, v, *fpNodes, loss, uint64(s), *fpDuration)
					if err != nil {
						return err
					}
					log.Info("fp", "variant", v, "loss", loss, "seed", s, "verdicts", r.Verdicts)
					w.Write([]string{r.Variant, itoa(r.Nodes), ftoa(r.Loss), itoa(int(r.Seed)), ftoa(r.Seconds), itoa(int(r.Verdicts)), ftoa(r.PerNodeMinute)})
					w.Flush()
				}
			}
		}
		return w.Error()
	})

	run("scale", func() error {
		w, close, err := csvFile(filepath.Join(*out, "scale.csv"),
			"nodes", "seed", "period_ms", "probe_per_period", "sync_per_period", "bytes_per_period",
			"first_suspect_ms", "first_dead_ms", "all_dead_ms", "informed")
		if err != nil {
			return err
		}
		defer close()
		for _, n := range ints(*sizes) {
			for s := 1; s <= *seeds; s++ {
				r, err := sim.Scale(p, n, uint64(s), *window)
				if err != nil {
					return err
				}
				log.Info("scale", "nodes", n, "seed", s, "all_dead_ms", r.AllDeadMs, "probe_per_period", r.ProbePerPeriod)
				w.Write([]string{itoa(r.Nodes), itoa(int(r.Seed)), ftoa(r.PeriodMs), ftoa(r.ProbePerPeriod), ftoa(r.SyncPerPeriod),
					ftoa(r.BytesPerPeriod), ftoa(r.FirstSuspectMs), ftoa(r.FirstDeadMs), ftoa(r.AllDeadMs), itoa(r.Informed)})
				w.Flush()
			}
		}
		return w.Error()
	})

	run("heartbeat", func() error {
		w, close, err := csvFile(filepath.Join(*out, "heartbeat_traffic.csv"), "nodes", "seed", "per_period")
		if err != nil {
			return err
		}
		defer close()
		for _, n := range ints(*hbSizes) {
			for s := 1; s <= *seeds; s++ {
				v, err := sim.HeartbeatTraffic(p, n, uint64(s), *window)
				if err != nil {
					return err
				}
				log.Info("heartbeat", "nodes", n, "seed", s, "per_period", v)
				w.Write([]string{itoa(n), itoa(s), ftoa(v)})
				w.Flush()
			}
		}
		return w.Error()
	})
}

func csvFile(path string, header ...string) (*csv.Writer, func(), error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, nil, err
	}
	w := csv.NewWriter(f)
	w.Write(header)
	return w, func() { w.Flush(); f.Close() }, nil
}

func floats(s string) []float64 {
	var out []float64
	for _, v := range strings.Split(s, ",") {
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "bad number %q\n", v)
			os.Exit(2)
		}
		out = append(out, f)
	}
	return out
}

func ints(s string) []int {
	var out []int
	for _, f := range floats(s) {
		out = append(out, int(f))
	}
	return out
}

func itoa(v int) string     { return strconv.Itoa(v) }
func ftoa(v float64) string { return strconv.FormatFloat(v, 'f', 4, 64) }
