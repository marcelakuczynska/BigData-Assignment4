from pathlib import Path
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

root = Path(__file__).resolve().parent
summary = pd.read_csv(root / "results_assignment4" / "summary.csv")
out = root / "figures"
out.mkdir(exist_ok=True)
methods = ["BasicSequential", "Parallel4", "Distributed1", "Distributed2", "Distributed4"]
colors = {"BasicSequential":"#64748b", "Parallel4":"#0b7191", "Distributed1":"#bc823e", "Distributed2":"#429b6f", "Distributed4":"#a35a8c"}
sizes = sorted(summary.n.unique())
plt.rcParams.update({"font.size":9,"axes.spines.top":False,"axes.spines.right":False,"axes.grid":True,"grid.alpha":.22})

def save(name, draw):
    fig,ax=plt.subplots(figsize=(7.1,3.8))
    draw(ax)
    ax.set_axisbelow(True)
    fig.tight_layout()
    fig.savefig(out / name, dpi=190, bbox_inches="tight")
    plt.close(fig)

def runtime(ax):
    for m in methods:
        a=summary[summary.method==m].sort_values("n")
        ax.plot(a.n,a.median_ms,"o-",lw=1.75,ms=4.5,label=m,color=colors[m])
    ax.set_yscale("log");ax.set_xticks(sizes)
    ax.set_xlabel("Matrix side length n");ax.set_ylabel("Median end-to-end time (ms, log scale)")
    ax.set_title("Execution time on one laptop");ax.legend(fontsize=7.5,ncol=2,frameon=False)
save("fig1_runtime.png",runtime)

def scale(ax):
    for n in sizes:
        a=summary[(summary.n==n)&summary.method.str.startswith("Distributed")].sort_values("workers")
        ax.plot(a.workers,a.iloc[0].median_ms/a.median_ms,"o-",ms=4,lw=1.6,label=f"n={n}")
    ax.plot([1,2,4],[1,2,4],"--",lw=1.2,color="#5c6872",label="Ideal scaling")
    ax.set_xticks([1,2,4]);ax.set_xlabel("Number of local RMI worker processes")
    ax.set_ylabel("Speedup relative to Distributed1")
    ax.set_title("Strong scaling of local RMI for fixed matrix sizes")
    ax.legend(fontsize=7.3,ncol=3,frameon=False)
save("fig2_local_scaling.png",scale)

def worker(ax):
    a=summary[(summary.n==768)&summary.method.str.startswith("Distributed")].sort_values("workers")
    x=np.arange(3);width=.34
    ax.bar(x-width/2,a.median_ms,width,color="#5b819b",label="End-to-end median")
    ax.bar(x+width/2,a.median_max_worker_compute_ms,width,color="#bb8564",label="Max worker compute, median")
    ax.set_xticks(x,labels=["1 process","2 processes","4 processes"])
    ax.set_ylabel("Time (ms)");ax.set_title("Local RMI at n=768: two timing boundaries")
    ax.legend(frameon=False,fontsize=8)
save("fig3_compute_vs_total.png",worker)

def payload(ax):
    for p in [1,2,4]:
        a=summary[summary.method==f"Distributed{p}"].sort_values("n")
        ax.plot(a.n,(a.estimated_payload_sent_bytes+a.estimated_payload_return_bytes)/1048576,
                "o-",lw=1.8,label=f"{p} process"+("es" if p!=1 else ""))
    ax.set_xticks(sizes);ax.set_xlabel("Matrix side length n")
    ax.set_ylabel("Estimated long[][] payload (MiB)")
    ax.set_title("Estimated primitive payload sent + returned (not measured traffic)")
    ax.legend(frameon=False,fontsize=8)
save("fig4_payload_estimate.png",payload)

def heap(ax):
    a=summary[summary.method=="Distributed2"].sort_values("n")
    ax.plot(a.n,a.median_coordinator_heap_mib,"o-",lw=1.8,label="Coordinator JVM heap snapshot")
    ax.plot(a.n,a.median_max_worker_heap_mib,"s--",lw=1.8,label="Largest worker JVM heap snapshot")
    ax.set_xticks(sizes);ax.set_xlabel("Matrix side length n")
    ax.set_ylabel("Heap used (MiB, snapshot)")
    ax.set_title("Local RMI with 2 processes: separate heap observations")
    ax.legend(fontsize=8,frameon=False)
save("fig5_memory_snapshots.png",heap)
print("Saved five figures in",out)
