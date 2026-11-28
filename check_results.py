from pathlib import Path
import pandas as pd

folder = Path(__file__).resolve().parent / "results_assignment4"
r = pd.read_csv(folder / "raw_runs.csv")
w = pd.read_csv(folder / "raw_worker_details.csv")
s = pd.read_csv(folder / "summary.csv")
assert len(r) == 125 and len(w) == 175 and len(s) == 25
assert r.status.eq("ok").all()
for row in s.itertuples():
    x = r[(r.n == row.n) & (r.method == row.method)]
    assert len(x) == 5
    assert abs(x.end_to_end_ms.median() - row.median_ms) < 1e-5
    assert abs((x.end_to_end_ms.quantile(.75) - x.end_to_end_ms.quantile(.25)) - row.iqr_ms) < 1e-5
    z=s[s.n == row.n]
    t0=z[z.method == "BasicSequential"].iloc[0].median_ms
    tp=z[z.method == "Parallel4"].iloc[0].median_ms
    assert abs(t0 / row.median_ms - row.speedup_vs_basic) < 1e-5
    assert abs(tp / row.median_ms - row.speedup_vs_parallel4) < 1e-5
for (n,workers,rep), sub in w.groupby(["n","workers","repetition"]):
    assert len(sub) == workers
    assert sub.rows.sum() == n
    item = r[(r.n==n)&(r.workers==workers)&(r.method == f"Distributed{workers}")&(r.repetition==rep)].iloc[0]
    assert sub.estimated_payload_sent_bytes.sum() == item.estimated_payload_sent_bytes
    assert sub.estimated_payload_return_bytes.sum() == item.estimated_payload_return_bytes
    assert abs(sub.compute_ms.max() - item.max_worker_compute_ms) < 1e-5
print("OK: 125 full-run records, 175 per-worker records, 25 summaries. Timing, IQR, speedups, row counts, payload and compute timestamps agree.")
