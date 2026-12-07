"""Analisis hasil eksperimen: gabung log -> CSV mentah per pesan, CSV ringkasan,
tabel keberhasilan/loss, dan grafik (matplotlib).

Pemakaian:  python -m mcgw.analyze results/<run-id>
Struktur  : results/<run-id>/<skenario>/{sent,received,conversion,resources}.csv + meta.json
Keluaran  : <skenario>/raw_messages.csv, results/<run-id>/summary/*.csv|*.md|*.png"""
import argparse
import json
import math
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

# Hasil pembanding artikel (Sumadi dkk., 2021): (arah, pesan/detik) -> (delay, RTT, loss%)
ARTICLE = {
    ("mqtt2coap", 10): (52.43407, 52.9, 0.0),
    ("mqtt2coap", 20): (53.11167, 53.5, 0.0),
    ("coap2mqtt", 10): (0.179852, 0.1, 92.53731),
    ("coap2mqtt", 20): (0.182637, 0.1, 95.52239),
}


def _read(path, cols):
    p = Path(path)
    if not p.exists():
        return pd.DataFrame(columns=cols)
    return pd.read_csv(p)


def p95(s):
    s = pd.Series(s).dropna()
    return float(np.percentile(s, 95)) if len(s) else float("nan")


def merge_scenario(sdir: Path) -> pd.DataFrame:
    """Gabungkan sent + conversion + received menjadi satu baris per pesan."""
    meta = json.loads((sdir / "meta.json").read_text())
    sent = _read(sdir / "sent.csv", ["id", "sequence", "rep", "sent_ts", "payload_sha256", "payload_bytes"])
    rec = _read(sdir / "received.csv", ["id", "recv_ts", "payload_sha256", "integrity_ok", "via"])
    conv = _read(sdir / "conversion.csv", ["direction", "id", "sequence", "receive_ts",
                                           "convert_start_ts", "convert_end_ts",
                                           "convert_delay_s", "action", "detail"])
    for df, cols in ((sent, ["sent_ts"]), (rec, ["recv_ts"]),
                     (conv, ["receive_ts", "convert_start_ts", "convert_end_ts", "convert_delay_s"])):
        for c in cols:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    rec = rec.drop_duplicates("id").rename(columns={"payload_sha256": "recv_sha256"})
    conv_ok = conv[conv["action"] == "converted"].drop_duplicates("id")
    conv_ok = conv_ok[["id", "receive_ts", "convert_start_ts", "convert_end_ts", "convert_delay_s"]]
    conv_ok = conv_ok.rename(columns={"receive_ts": "conv_receive_ts", "convert_start_ts": "conv_start_ts",
                                      "convert_end_ts": "conv_end_ts", "convert_delay_s": "conv_delay_s"})
    raw = sent.merge(conv_ok, on="id", how="left").merge(
        rec[["id", "recv_ts", "recv_sha256", "integrity_ok"]], on="id", how="left")
    raw["received"] = raw["recv_ts"].notna()
    raw["payload_match"] = raw["received"] & (raw["recv_sha256"] == raw["payload_sha256"])
    raw["integrity_ok"] = raw["integrity_ok"].fillna(0).astype(int)
    raw["delivered"] = raw["payload_match"] & (raw["integrity_ok"] == 1)
    raw["e2e_delay_s"] = np.where(raw["received"], raw["recv_ts"] - raw["sent_ts"], np.nan)
    raw.insert(0, "scenario", meta["name"])
    raw.drop(columns=["recv_sha256"]).to_csv(sdir / "raw_messages.csv", index=False)
    return raw


def load_resources(sdir: Path, meta: dict, t0: float) -> pd.DataFrame:
    res = _read(sdir / "resources.csv", ["ts", "cpu_percent", "cpu_percent_norm", "rss_mb"])
    if res.empty:
        res["rep"] = []
        return res
    res["rep"] = np.floor((res["ts"] - t0) / meta["rep_seconds"]).astype(int) + 1
    return res[(res["rep"] >= 1) & (res["rep"] <= meta["reps"])].copy()


def summarize_scenario(sdir: Path):
    meta = json.loads((sdir / "meta.json").read_text())
    raw = merge_scenario(sdir)
    t0 = raw["sent_ts"].min() if len(raw) else 0.0
    res = load_resources(sdir, meta, t0)
    rows = []
    for rep in range(1, meta["reps"] + 1):
        sub = raw[raw["rep"] == rep]
        n, d = len(sub), int(sub["delivered"].sum())
        r = res[res["rep"] == rep]
        e2e = sub.loc[sub["delivered"], "e2e_delay_s"]
        cd = sub["conv_delay_s"].dropna()
        rows.append({
            "scenario": meta["name"], "direction": meta["direction"], "rep": rep,
            "n_sent": n, "n_delivered": d,
            "success_pct": 100.0 * d / n if n else math.nan,
            "loss_pct": 100.0 * (n - d) / n if n else math.nan,
            "n_converted": int(sub["conv_delay_s"].notna().sum()),
            "e2e_delay_mean_s": e2e.mean(), "e2e_delay_p95_s": p95(e2e), "e2e_delay_max_s": e2e.max(),
            "conv_delay_mean_s": cd.mean(), "conv_delay_p95_s": p95(cd), "conv_delay_max_s": cd.max(),
            "cpu_mean_pct": r["cpu_percent"].mean(), "cpu_peak_pct": r["cpu_percent"].max(),
            "cpu_p95_pct": p95(r["cpu_percent"]),
            "cpu_norm_mean_pct": r["cpu_percent_norm"].mean(),
            "mem_mean_mb": r["rss_mb"].mean(), "mem_peak_mb": r["rss_mb"].max(),
            "mem_p95_mb": p95(r["rss_mb"]), "n_cpu_samples": len(r),
        })
    per_rep = pd.DataFrame(rows)

    n, d = len(raw), int(raw["delivered"].sum())
    e2e = raw.loc[raw["delivered"], "e2e_delay_s"]
    cd = raw["conv_delay_s"].dropna()
    overall = {
        "scenario": meta["name"], "direction": meta["direction"], "mode": meta["mode"],
        "rate_per_s": meta.get("rate"), "reps": meta["reps"], "payload_chars": meta["payload_size"],
        "poll_interval_s": meta["poll_interval"],
        "n_sent": n, "n_delivered": d,
        "success_pct_pooled": 100.0 * d / n if n else math.nan,
        "loss_pct_pooled": 100.0 * (n - d) / n if n else math.nan,
        "success_pct_mean_of_reps": per_rep["success_pct"].mean(),
        "loss_pct_mean_of_reps": per_rep["loss_pct"].mean(),
        "e2e_delay_mean_s": e2e.mean(), "e2e_delay_p95_s": p95(e2e),
        "conv_delay_mean_s": cd.mean(), "conv_delay_p95_s": p95(cd),
        "cpu_mean_pct": res["cpu_percent"].mean(), "cpu_peak_pct": res["cpu_percent"].max(),
        "cpu_p95_pct": p95(res["cpu_percent"]), "cpu_norm_mean_pct": res["cpu_percent_norm"].mean(),
        "mem_mean_mb": res["rss_mb"].mean(), "mem_peak_mb": res["rss_mb"].max(),
        "mem_p95_mb": p95(res["rss_mb"]),
    }
    lost = raw.loc[~raw["delivered"], "id"].tolist()
    (sdir / "lost_ids.txt").write_text("\n".join(lost) + ("\n" if lost else ""))
    return meta, raw, res, per_rep, overall


# --------------------------------------------------------------------------
def _md_table(df: pd.DataFrame, floatfmt="{:.2f}") -> str:
    cols = [df.index.name or ""] + [str(c) for c in df.columns]
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for idx, row in df.iterrows():
        cells = [str(idx)] + [floatfmt.format(v) if isinstance(v, (float, np.floating)) else str(v)
                              for v in row]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def _line_figure(per_rep, metrics, ylabel, title, path, ramp_names, logy=False):
    """metrics: list[(kolom, label, style)]; satu panel per skenario."""
    names = [n for n in ramp_names if n in set(per_rep["scenario"])]
    if not names:
        return
    fig, axes = plt.subplots(1, len(names), figsize=(5.8 * len(names), 4.2), squeeze=False)
    for ax, name in zip(axes[0], names):
        d = per_rep[per_rep["scenario"] == name]
        for col, label, style in metrics:
            ax.plot(d["rep"], d[col], style, label=label)
        ax.set_title(name)
        ax.set_xlabel("Pengulangan (menit ke-)")
        ax.set_ylabel(ylabel)
        ax.set_xticks(sorted(d["rep"].unique()))
        if logy:
            ax.set_yscale("log")
        ax.grid(alpha=.3)
        if len(metrics) > 1:
            ax.legend()
    fig.suptitle(title)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def analyze_run(run_dir) -> Path:
    run_dir = Path(run_dir)
    out = run_dir / "summary"
    out.mkdir(exist_ok=True)
    metas, per_reps, overalls, ress, raws = [], [], [], {}, []
    for sdir in sorted(p for p in run_dir.iterdir() if (p / "meta.json").exists()):
        meta, raw, res, per_rep, overall = summarize_scenario(sdir)
        metas.append(meta)
        per_reps.append(per_rep)
        overalls.append(overall)
        raws.append(raw.drop(columns=["recv_sha256"], errors="ignore"))
        ress[meta["name"]] = (meta, raw, res)
    if not metas:
        raise SystemExit(f"tidak ada skenario di {run_dir}")
    per_rep = pd.concat(per_reps, ignore_index=True)
    overall = pd.DataFrame(overalls)
    per_rep.to_csv(out / "summary_per_rep.csv", index=False)
    overall.to_csv(out / "summary_overall.csv", index=False)
    pd.concat(raws, ignore_index=True).to_csv(out / "raw_all_messages.csv", index=False)

    ramp = [m["name"] for m in metas if m["mode"] == "ramp"]
    # Tabel keberhasilan & loss (baris = pengulangan, kolom = skenario) + rerata
    md = []
    for col, fname, title in (("success_pct", "table_success", "Keberhasilan konversi (%)"),
                              ("loss_pct", "table_loss", "Conversion loss (%)")):
        sub = per_rep[per_rep["scenario"].isin(ramp)]
        if sub.empty:
            continue
        piv = sub.pivot(index="rep", columns="scenario", values=col)
        piv.index.name = "rep"
        piv.loc["rerata"] = piv.mean()
        piv.to_csv(out / f"{fname}.csv")
        md += [f"### {title}", "", _md_table(piv), ""]
    if md:
        (out / "tables.md").write_text("\n".join(md))

    # Grafik wajib
    _line_figure(per_rep, [("e2e_delay_mean_s", "rerata", "o-")], "Delay ujung ke ujung (s)",
                 "Rerata delay ujung ke ujung per pengulangan", out / "graph_e2e_delay.png", ramp)
    _line_figure(per_rep, [("conv_delay_mean_s", "rerata", "o-")], "Delay konversi (s)",
                 "Rerata delay konversi per pengulangan", out / "graph_conversion_delay.png", ramp)
    _line_figure(per_rep, [("cpu_mean_pct", "rerata", "o-"), ("cpu_p95_pct", "p95", "s--"),
                           ("cpu_peak_pct", "puncak", "^:")], "CPU conversion server (% 1 core)",
                 "Penggunaan CPU conversion server per pengulangan", out / "graph_cpu.png", ramp)
    # Grafik tambahan
    _line_figure(per_rep, [("mem_mean_mb", "rerata", "o-"), ("mem_peak_mb", "puncak", "^:")],
                 "RSS (MB)", "Memori conversion server per pengulangan", out / "graph_memory.png", ramp)
    _line_figure(per_rep, [("success_pct", "keberhasilan", "o-"), ("loss_pct", "loss", "s--")],
                 "Persen", "Keberhasilan konversi & loss per pengulangan", out / "graph_success_loss.png", ramp)

    # Deret waktu CPU mentah
    names = [n for n in ramp if n in ress]
    if names:
        fig, axes = plt.subplots(1, len(names), figsize=(5.8 * len(names), 4.2), squeeze=False)
        for ax, n in zip(axes[0], names):
            meta, raw, res = ress[n]
            t0 = raw["sent_ts"].min()
            ax.plot(res["ts"] - t0, res["cpu_percent"], lw=.8)
            for k in range(1, meta["reps"] + 1):
                ax.axvline((k - 1) * meta["rep_seconds"], color="gray", ls=":", lw=.6)
            ax.set_title(n)
            ax.set_xlabel("Waktu sejak pesan pertama (s)")
            ax.set_ylabel("CPU (% 1 core)")
            ax.grid(alpha=.3)
        fig.suptitle("Deret waktu CPU conversion server (sampling psutil)")
        fig.tight_layout()
        fig.savefig(out / "graph_cpu_timeseries.png", dpi=150)
        plt.close(fig)

    # Perbandingan dengan artikel (skenario fixed)
    rows = []
    for o in overalls:
        if o["mode"] == "fixed" and (o["direction"], int(o["rate_per_s"])) in ARTICLE:
            ad, artt, al = ARTICLE[(o["direction"], int(o["rate_per_s"]))]
            rows.append({"scenario": o["scenario"], "direction": o["direction"],
                         "rate_per_s": o["rate_per_s"], "payload_chars": o["payload_chars"],
                         "ours_conv_delay_mean_s": o["conv_delay_mean_s"],
                         "ours_e2e_delay_mean_s": o["e2e_delay_mean_s"],
                         "ours_loss_pct": o["loss_pct_pooled"],
                         "article_delay_s": ad, "article_rtt_s": artt, "article_loss_pct": al})
    if rows:
        pd.DataFrame(rows).to_csv(out / "article_comparison.csv", index=False)
    print(f"Analisis selesai -> {out}")
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("run_dir")
    analyze_run(ap.parse_args().run_dir)


if __name__ == "__main__":
    main()
