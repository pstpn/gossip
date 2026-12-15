"""Aggregate runs, keeping completion probabilities separate from conditional times."""

import csv
import gzip
from collections import defaultdict
from math import ceil
from pathlib import Path
from statistics import mean, median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import ScalarFormatter

OUT = Path("results")
STYLE = {
    "singlecast": ("Single cast", "#81498a", "s"),
    "multicast": ("Multicast", "#c24f19", "^"),
    "broadcast": ("Broadcast", "#333e4b", "D"),
    "push": ("Push", "#1366ac", "o"),
    "pull": ("Pull", "#a33446", "v"),
    "push-pull": ("Push-pull", "#00816a", "P"),
}


def summarize(rows):
    result = {}
    for threshold in (95, 100):
        samples = (float(r[f"t{threshold}_ms"]) for r in rows)
        times = sorted(t for t in samples if t >= 0)
        result[f"success{threshold}_pct"] = round(100 * len(times) / len(rows), 3)
        result[f"t{threshold}_median_ms"] = round(median(times), 6) if times else None
        result[f"t{threshold}_p95_ms"] = times[ceil(0.95 * len(times)) - 1] if times else None
    result["coverage_pct"] = round(mean(100 * int(r["reached"]) / int(r["alive"]) for r in rows), 3)
    for name in ("sent", "received", "dropped", "requests", "source_sent"):
        result["mean_" + name] = round(mean(int(r[name]) for r in rows), 3)
    return result


def aggregate():
    groups = defaultdict(list)
    with (OUT / "runs.csv").open() as stream:
        reader = csv.DictReader(stream)
        keys = reader.fieldnames[:reader.fieldnames.index("seed")]
        for row in reader:
            groups[tuple(row[k] for k in keys)].append(row)
    data = []
    for key, rows in groups.items():
        data.append({**dict(zip(keys, key)), "trials": len(rows), **summarize(rows)})
    with (OUT / "summary.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=data[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(data)
    with gzip.GzipFile(OUT / "runs.csv.gz", "wb", mtime=0) as archive:
        archive.write((OUT / "runs.csv").read_bytes())
    return data


def chart(data, series, x_key, x_label, metrics):
    fig, axes = plt.subplots(1, 2, figsize=(9.4, 4.1))
    fig.subplots_adjust(left=.085, right=.97, top=.88, bottom=.28, wspace=.26)
    for ax, (metric, label) in zip(axes, metrics):
        for protocol, (name, color, marker) in STYLE.items():
            runs = [r for r in data if r["series"] == series and r["protocol"] == protocol]
            if not runs:
                continue
            x = [round(100 * float(r[x_key])) if x_key == "loss" else int(r[x_key]) for r in runs]
            ax.plot(x, [r[metric] for r in runs], label=name, color=color, marker=marker,
                    linewidth=1.8, markersize=5, markerfacecolor="white", markeredgewidth=1.45)
        ax.set_xticks(x)
        ax.set_xlabel(x_label, labelpad=6)
        ax.set_title(label, loc="left", fontsize=12, pad=10)
        ax.grid(axis="y", color="#dce3e8", linewidth=.8)
        ax.spines[["right", "top", "left"]].set_visible(False)
        ax.spines["bottom"].set_color("#adb7c1")
        ax.tick_params(length=0, pad=5)
        if series == "loss":
            ax.set_yscale("log")
            ax.set_yticks([1, 2, 5, 10, 20, 50, 100, 200])
            ax.yaxis.set_major_formatter(ScalarFormatter())
            ax.minorticks_off()
        else:
            ax.set_ylim(bottom=0)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=len(labels), frameon=False,
               columnspacing=1.3, handletextpad=.5, borderaxespad=.5)
    for ext in ("png", "pdf"):
        fig.savefig(OUT / f"{series}.{ext}", dpi=180, metadata={"CreationDate": None} if ext == "pdf" else {})
    plt.close(fig)


if __name__ == "__main__":
    plt.rcParams.update({"pdf.fonttype": 42, "font.size": 11, "text.color": "#192f40"})
    data = aggregate()
    time = ("t100_median_ms", "Median T₁₀₀, ms")
    messages = ("mean_sent", "Mean datagrams sent")
    chart(data, "loss", "loss", "Injected loss, %", [("t95_median_ms", "Median T₉₅, ms"), time])
    gossip = [r for r in data if r["protocol"] in ("push", "pull", "push-pull")]
    chart(gossip, "failures", "failed", "Offline nodes", [time, messages])
    chart(gossip, "fanout", "fanout", "Peers per tick", [time, messages])
