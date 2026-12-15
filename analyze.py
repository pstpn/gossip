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
PROTOCOLS = ("singlecast", "multicast", "broadcast", "push", "pull", "push-pull")
NAMES = ("Single cast", "Multicast", "Broadcast", "Push", "Pull", "Push-pull")
STYLE = {
    "font.family": "serif",
    "font.serif": ["Times New Roman", "STIXGeneral", "DejaVu Serif"],
    "mathtext.fontset": "stix",
    "font.size": 10,
    "pdf.fonttype": 42,
    "axes.linewidth": 0.6,
    "axes.axisbelow": True,
    "axes.grid": True,
    "grid.color": "0.85",
    "grid.linewidth": 0.4,
    "xtick.top": True,
    "ytick.right": True,
    "lines.linewidth": 1.15,
    "lines.markersize": 4.5,
    "lines.markeredgewidth": 0.85,
    "legend.fancybox": False,
    "legend.framealpha": 1,
    "legend.edgecolor": "black",
    "patch.linewidth": 0.55,
}
for axis in ("xtick", "ytick"):
    STYLE.update({
        f"{axis}.direction": "in",
        f"{axis}.major.width": 0.6,
        f"{axis}.major.size": 3,
        f"{axis}.labelsize": 9,
    })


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
    raw = OUT / "runs.csv"
    archive = OUT / "runs.csv.gz"
    with (raw.open() if raw.exists() else gzip.open(archive, "rt")) as stream:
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
    if raw.exists():
        with gzip.GzipFile(archive, "wb", mtime=0) as compressed:
            compressed.write(raw.read_bytes())
    return data


def observations(data, series, protocol, key):
    rows = (r for r in data if r["series"] == series and r["protocol"] == protocol)
    return sorted(rows, key=lambda r: float(r[key]))


def loss_chart(data, label):
    # Separate panels keep the three nearly coincident direct protocols legible.
    fig, axes = plt.subplots(2, 3, figsize=(6.65, 4.05), sharex=True, sharey=True)
    fig.subplots_adjust(left=.105, right=.985, bottom=.237, top=.92, wspace=.12, hspace=.36)
    for ax, protocol, name in zip(axes.flat, PROTOCOLS, NAMES):
        rows = observations(data, "loss", protocol, "loss")
        x = [round(100 * float(r["loss"])) for r in rows]
        ax.plot(x, [r["t100_median_ms"] for r in rows], "o-", color="black",
                label=r"$T_{100}$", markersize=4.7)
        ax.plot(x, [r["t95_median_ms"] for r in rows], "s--", color="0.35",
                label=r"$T_{95}$", markerfacecolor="white", markersize=3.6)
        ax.set_title(name, fontsize=11, pad=4)
        ax.set_xticks(x)
        ax.set_yscale("log")
        ax.set_yticks([1, 3, 10, 30, 100, 300])
        ax.yaxis.set_major_formatter(ScalarFormatter())
        ax.minorticks_off()
    fig.supylabel(label("Median delivery time (ms)"), x=.008, fontsize=11)
    fig.supxlabel(label("Packet loss (%)"), y=.118, fontsize=11)
    handles, names = axes[0, 0].get_legend_handles_labels()
    fig.legend(handles[::-1], names[::-1], loc="lower center", ncol=2, borderaxespad=.35)
    return fig


def gossip_chart(data, label, series, key, xlabel):
    fig, axes = plt.subplots(1, 2, figsize=(6.65, 3.05))
    fig.subplots_adjust(left=.084, right=.98, bottom=.31, top=.895, wspace=.30)
    styles = [
        dict(marker="o", linestyle="-", color="black"),
        dict(marker="s", linestyle="--", color="0.25", markerfacecolor="white"),
        dict(marker="^", linestyle="-.", color="0.43", markersize=5.1),
    ]
    metrics = [("t100_median_ms", label(r"Median $T_{100}$ (ms)")),
               ("mean_sent", label("Mean datagrams sent"))]
    for ax, (metric, title) in zip(axes, metrics):
        for protocol, name, style in zip(PROTOCOLS[3:], NAMES[3:], styles):
            rows = observations(data, series, protocol, key)
            x = [int(r[key]) for r in rows]
            ax.plot(x, [r[metric] for r in rows], label=name, **style)
        ax.set_xticks(x)
        ax.margins(y=.09)
        ax.set_ylim(bottom=0)
        ax.set_xlabel(label(xlabel), fontsize=10.5)
        ax.set_title(title, fontsize=11, pad=6)
    fig.legend(*axes[0].get_legend_handles_labels(), loc="lower center", ncol=3, borderaxespad=.35)
    return fig


def figures(data, label=str):
    with plt.rc_context(STYLE):
        yield "loss", loss_chart(data, label)
        yield "failures", gossip_chart(data, label, "failures", "failed", "Offline nodes")
        yield "fanout", gossip_chart(data, label, "fanout", "fanout", "Peers per cycle")


if __name__ == "__main__":
    for name, figure in figures(aggregate()):
        figure.savefig(OUT / f"{name}.png", dpi=300)
        figure.savefig(OUT / f"{name}.pdf", metadata={"CreationDate": None})
        plt.close(figure)
