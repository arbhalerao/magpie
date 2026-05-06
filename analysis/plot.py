import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SURFACE = "#fcfcfb"
TEXT = "#0b0b0b"
MUTED = "#52514e"
GRID = "#e4e3df"
BLUE, ORANGE, AQUA = "#2a78d6", "#eb6834", "#1baf7a"

plt.rcParams.update({
    "figure.facecolor": SURFACE,
    "axes.facecolor": SURFACE,
    "axes.edgecolor": GRID,
    "axes.labelcolor": MUTED,
    "axes.titlecolor": TEXT,
    "axes.titlesize": 13,
    "axes.titleweight": "semibold",
    "axes.titlelocation": "left",
    "axes.grid": True,
    "grid.color": GRID,
    "grid.linewidth": 0.8,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "xtick.color": MUTED,
    "ytick.color": MUTED,
    "font.size": 10,
    "legend.frameon": False,
    "legend.labelcolor": TEXT,
})


def read(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def summarise(rows, key, value):
    groups = defaultdict(list)
    for r in rows:
        groups[key(r)].append(value(r))
    xs = sorted(groups)
    med = [statistics.median(groups[x]) for x in xs]
    lo = [min(groups[x]) for x in xs]
    hi = [max(groups[x]) for x in xs]
    return xs, med, lo, hi


def line(ax, xs, med, lo, hi, color, marker, label, dashed=False):
    ax.fill_between(xs, lo, hi, color=color, alpha=0.12, linewidth=0)
    ax.plot(xs, med, color=color, linewidth=2, marker=marker, markersize=6,
            markeredgecolor=SURFACE, markeredgewidth=1.5, label=label,
            linestyle="--" if dashed else "-")
    ax.annotate(label, (xs[-1], med[-1]), xytext=(8, 0), textcoords="offset points",
                va="center", color=TEXT, fontsize=9)


def finish(fig, ax, out, caption):
    ax.legend(loc="upper left")
    fig.text(0.01, 0.01, caption, color=MUTED, fontsize=8)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    fig.savefig(out, dpi=160)
    plt.close(fig)


def false_positives(results, out):
    rows = read(results / "false_positives.csv")
    fig, ax = plt.subplots(figsize=(8, 4.6))
    names = {"swim": "SWIM", "swim-no-suspicion": "SWIM without suspicion", "heartbeat": "Heartbeats"}
    styles = {"swim": (BLUE, "o"), "swim-no-suspicion": (ORANGE, "s"), "heartbeat": (AQUA, "^")}
    summary = {}
    for variant in ["heartbeat", "swim-no-suspicion", "swim"]:
        sub = [r for r in rows if r["variant"] == variant]
        if not sub:
            continue
        xs, med, lo, hi = summarise(sub, lambda r: float(r["loss"]) * 100, lambda r: float(r["per_node_minute"]))
        line(ax, xs, med, lo, hi, *styles[variant], names[variant])
        summary[variant] = dict(zip(xs, med))
    ax.set_yscale("symlog", linthresh=0.1)
    ax.set_xlabel("packet loss (%)")
    ax.set_ylabel("wrong \"dead\" verdicts per node per minute")
    ax.set_title("False positives under packet loss (50 healthy nodes)")
    ax.set_xlim(right=ax.get_xlim()[1] * 1.15)
    nodes = rows[0]["nodes"]
    seeds = len({r["seed"] for r in rows})
    finish(fig, ax, out, f"{nodes} nodes, 200 ms period, {seeds} runs per point. Line = median, band = min to max. Log scale above 0.1.")
    return summary


def detection(results, out):
    rows = [r for r in read(results / "scale.csv") if float(r["all_dead_ms"]) > 0]
    period = float(rows[0]["period_ms"])
    fig, ax = plt.subplots(figsize=(8, 4.6))
    series = [
        ("first_suspect_ms", "first suspicion", BLUE, "o"),
        ("first_dead_ms", "first node declares it dead", ORANGE, "s"),
        ("all_dead_ms", "every node knows", AQUA, "^"),
    ]
    summary = {}
    for col, label, color, marker in series:
        xs, med, lo, hi = summarise(rows, lambda r: int(r["nodes"]), lambda r, c=col: float(r[c]) / period)
        line(ax, xs, med, lo, hi, color, marker, label)
        summary[col] = dict(zip(xs, med))
    ax.set_xscale("log")
    ax.set_xticks(sorted({int(r["nodes"]) for r in rows}))
    ax.get_xaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())
    ax.set_xlabel("cluster size (nodes)")
    ax.set_ylabel("protocol periods after the crash")
    ax.set_title("How long until a crash is noticed and known everywhere")
    ax.set_xlim(right=ax.get_xlim()[1] * 2.2)
    seeds = len({r["seed"] for r in rows})
    finish(fig, ax, out, f"{int(period)} ms period, suspicion multiplier 4, {seeds} runs per point. Line = median, band = min to max.")
    return summary


def traffic(results, out):
    rows = read(results / "scale.csv")
    hb = read(results / "heartbeat_traffic.csv")
    fig, ax = plt.subplots(figsize=(8, 4.6))
    summary = {}

    xs, med, lo, hi = summarise(hb, lambda r: int(r["nodes"]), lambda r: float(r["per_period"]))
    line(ax, xs, med, lo, hi, AQUA, "^", "heartbeats (measured)")
    summary["heartbeat"] = dict(zip(xs, med))
    sizes = sorted({int(r["nodes"]) for r in rows})
    extra = [n for n in sizes if n >= xs[-1]]
    if len(extra) > 1:
        ax.plot(extra, [n - 1 for n in extra], color=AQUA, linewidth=2, linestyle="--")
        ax.annotate("heartbeats, N − 1", (extra[-1], extra[-1] - 1), xytext=(8, 0),
                    textcoords="offset points", va="center", color=TEXT, fontsize=9)

    for col, label, color, marker in [("sync_per_period", "SWIM full-state sync", ORANGE, "s"),
                                      ("probe_per_period", "SWIM probes", BLUE, "o")]:
        xs, med, lo, hi = summarise(rows, lambda r: int(r["nodes"]), lambda r, c=col: float(r[c]))
        line(ax, xs, med, lo, hi, color, marker, label)
        summary[col] = dict(zip(xs, med))

    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xticks(sizes)
    ax.get_xaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())
    ax.set_xlabel("cluster size (nodes)")
    ax.set_ylabel("packets sent per node per period")
    ax.set_title("Messages per node as the cluster grows")
    ax.set_xlim(right=ax.get_xlim()[1] * 2.2)
    finish(fig, ax, out, "Healthy cluster, 1 s period, 20 s window. Dashed line extends heartbeats past the largest size measured.")
    return summary


def main():
    results = Path(sys.argv[1] if len(sys.argv) > 1 else "results")
    out = Path(sys.argv[2] if len(sys.argv) > 2 else "docs/charts")
    out.mkdir(parents=True, exist_ok=True)

    fp = false_positives(results, out / "false_positives.png")
    det = detection(results, out / "detection.png")
    tr = traffic(results, out / "traffic.png")

    print("false positives, median verdicts per node per minute")
    for variant, points in fp.items():
        print(f"  {variant:20s}", "  ".join(f"{k:g}%: {v:.3g}" for k, v in points.items()))
    print("detection, median protocol periods")
    for col, points in det.items():
        print(f"  {col:20s}", "  ".join(f"{k}: {v:.1f}" for k, v in points.items()))
    print("traffic, median packets per node per period")
    for col, points in tr.items():
        print(f"  {col:20s}", "  ".join(f"{k}: {v:.2f}" for k, v in points.items()))


if __name__ == "__main__":
    main()
