"""Audit saved request latencies and plot their empirical upper-tail distribution.

Run from any directory with the existing matplotlib installation::

    python storage/bench/plot_feature_latency.py

Only reads the benchmark JSON. Its raw samples and reported metrics are unchanged.
Use --audit-only to print the statistical audit without importing matplotlib.
"""
from __future__ import annotations

import argparse
from bisect import bisect_left
import hashlib
import json
import math
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SERIES = (
    ("lsm", "LSM", "lsm_request_us", "#D55E00", "-"),
    ("searchsorted", "NumPy searchsorted", "searchsorted_request_us", "#0072B2", "--"),
)


def percentile_linear(ordered: list[float], percentile: float) -> float:
    """Linear interpolation at (n - 1) * p, independent of numpy.percentile."""
    index = (len(ordered) - 1) * percentile / 100
    low, high = math.floor(index), math.ceil(index)
    return ordered[low] + (ordered[high] - ordered[low]) * (index - low)


def audit(data: dict, source_sha256: str) -> tuple[dict, dict[str, list[float]]]:
    expected = int(data["requests"])
    if expected != 5000 or data["candidates_per_request"] != 100:
        raise ValueError("This audit requires 5,000 requests with 100 candidates each")
    report = {
        "input_sha256": source_sha256,
        "source": data["source"],
        "pairs": data["pairs"],
        "requests_per_backend": expected,
        "candidates_per_request": data["candidates_per_request"],
        "percentile_method": "linear interpolation at (n-1)*p; mean via math.fsum/n",
        "threshold_rule": "strictly greater than threshold; all samples retained",
        "backends": {},
    }
    ordered_samples = {}
    for key, _, field, _, _ in SERIES:
        samples = [float(value) for value in data[f"{field}_samples"]]
        if len(samples) != expected or not all(math.isfinite(x) and x > 0 for x in samples):
            raise ValueError(f"{field}: expected 5,000 positive finite samples")
        ordered = sorted(samples)
        ordered_samples[key] = ordered
        recomputed = {
            "p50": percentile_linear(ordered, 50),
            "p99": percentile_linear(ordered, 99),
            "mean": math.fsum(samples) / len(samples),
        }
        differences = {name: value - float(data[field][name]) for name, value in recomputed.items()}
        if not all(math.isclose(value, float(data[field][name]), rel_tol=1e-12, abs_tol=1e-9)
                   for name, value in recomputed.items()):
            raise ValueError(f"{field}: raw-sample summary differs from reported metrics")
        tails = {}
        for threshold_us in (100, 1000, 10000):
            count = sum(value > threshold_us for value in samples)
            tails[str(threshold_us)] = {"count": count, "fraction": count / expected,
                                       "percent": 100 * count / expected}
        report["backends"][key] = {
            "n": len(samples),
            "request_us": {**recomputed, "min": ordered[0], "max": ordered[-1],
                           "p95": percentile_linear(ordered, 95),
                           "p99_9": percentile_linear(ordered, 99.9)},
            "recomputed_minus_reported_us": differences,
            "greater_than_us": tails,
        }
    return report, ordered_samples


def draw(data: dict, report: dict, ordered_samples: dict[str, list[float]], output: Path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import FuncFormatter

    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 10,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.alpha": 0.18,
        "legend.frameon": False, "savefig.dpi": 220,
    })
    fig, ax = plt.subplots(figsize=(8, 5.1))
    fig.subplots_adjust(left=0.11, right=0.97, bottom=0.25, top=0.76)
    fig.text(0.11, 0.94, "Purchase-history lookup latency", fontsize=16, weight="bold")
    fig.text(0.11, 0.89, "Real historical export · 100-candidate requests · 5,000 per backend", fontsize=10.5)
    fig.text(0.11, 0.845, "One pass · No warmup exclusion · LSM timed before NumPy", fontsize=10, color="#444444")

    for key, label, _, color, linestyle in SERIES:
        ordered = ordered_samples[key]
        unique = sorted(set(ordered))
        # Inclusive empirical survival probability; step 'pre' matches >= x.
        tail_percent = [100 * (len(ordered) - bisect_left(ordered, value)) / len(ordered)
                        for value in unique]
        p99_ms = report["backends"][key]["request_us"]["p99"] / 1000
        ax.step([value / 1000 for value in unique], tail_percent, where="pre",
                label=f"{label}  (p99 {p99_ms:.4g} ms)", color=color,
                linestyle=linestyle, linewidth=2)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_ylim(0.015, 130)
    all_values = [value / 1000 for ordered in ordered_samples.values() for value in ordered]
    ax.set_xlim(min(all_values) * 0.8, max(all_values) * 1.25)
    ax.set_yticks([0.02, 0.1, 1, 10, 100])
    ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}%"))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}"))
    ax.set_xlabel("Request latency (ms; logarithmic scale)", labelpad=7)
    ax.set_ylabel("Requests with latency ≥ x", labelpad=7)
    ax.axhline(1, color="#999999", linewidth=0.8, linestyle=":")
    for threshold_ms in (1, 10):
        ax.axvline(threshold_ms, color="#999999", linewidth=0.8, linestyle=":")
    ax.legend(loc="upper right", fontsize=9)

    footer = []
    for key, label, _, _, _ in SERIES:
        tails = report["backends"][key]["greater_than_us"]
        footer.append(f"{label}: >1 ms {tails['1000']['count']}/5,000 ({tails['1000']['percent']:.2f}%)"
                      f"; >10 ms {tails['10000']['count']}/5,000 ({tails['10000']['percent']:.2f}%)")
    fig.text(0.11, 0.12, footer[0], fontsize=9)
    fig.text(0.11, 0.078, footer[1], fontsize=9)
    fig.text(0.11, 0.033, f"Raw samples: real-feature-bench.json · Engine {data['engine_library_sha256'][:12]}",
             fontsize=8, color="#555555")
    output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output, metadata={"Description": "Empirical survival distribution of all saved request latency samples"})
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "results/real-feature-bench.json")
    parser.add_argument("--output", type=Path, default=ROOT / "results/feature-latency.png")
    parser.add_argument("--audit-only", action="store_true")
    args = parser.parse_args()
    raw = args.input.read_bytes()
    data = json.loads(raw)
    report, ordered = audit(data, hashlib.sha256(raw).hexdigest())
    print(json.dumps(report, indent=2))
    if not args.audit_only:
        draw(data, report, ordered, args.output)
        print(f"Saved {args.output}")


if __name__ == "__main__":
    main()
