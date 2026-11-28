# Assignment 4 — Local Java RMI Matrix Multiplication

Big Data, Universidad de Las Palmas de Gran Canaria, academic year 2026–2027. Experiment run on 28 November 2026.

**Important: this is a single-laptop, multi-process RMI experiment. It is not a multi-machine benchmark.** The Assignment 4 instructions permit this local alternative **only if the instructor approves it**. Approval has not been confirmed in this repository. Do not describe the results as cross-machine network scaling.

## Files

- `Assignment4Matrix.java` — unmodified Java 21 program from the student's IntelliJ project.
- `results_assignment4/raw_runs.csv` — 125 individual end-to-end times and coordinator JVM heap snapshots (5 sizes × 5 methods × 5 repetitions).
- `results_assignment4/raw_worker_details.csv` — 175 per-worker observations, including measured worker compute time and estimated numeric payload size.
- `results_assignment4/summary.csv` — medians, IQRs, speedup against both baselines and resource summaries.
- `results_assignment4/Experiment_Setup.txt` and `correctness_tests.txt` — run details and correctness checks.
- `results_assignment4/worker0.log` to `worker3.log` — worker startup logs.
- `plot_results.py`, `requirements.txt` — scripts and dependencies for figures.
- `check_results.py` — validate CSV arithmetic and per-worker row partitions.
- `figures/` — five charts generated from the saved CSV.
- `Assignment04_Report.pdf` — research report; `Assignment04_Report.docx` — editable version.

## Run with Java 21

On Windows PowerShell, from the folder containing `Assignment4Matrix.java`:

```powershell
javac -encoding UTF-8 Assignment4Matrix.java
java Assignment4Matrix
```

The program automatically starts four local JVM worker processes and a local RMI registry. It writes results to `results_assignment4/`, relative to the current working directory. Running it again **overwrites the recorded CSV**, so copy the original folder first or use a separate working directory. The test/quick mode `java Assignment4Matrix --quick` writes to `results_assignment4_quick/` and is not the full benchmark.

To regenerate figures (Python 3):

```powershell
python -m pip install -r requirements.txt
python check_results.py
python plot_results.py
```

## Inputs and comparison

Five fixed matrix sizes: 128, 256, 384, 512, 768. Two square `long[][]` matrices per size; entries 0–9; `java.util.Random` with seed `20261128 + n`. The same A and B are used across all methods at a size. Two warmups and five measured runs per configuration, with rotating method order.

- BasicSequential: i-j-k loops, corresponding to Java baseline from Assignment 1.
- Parallel4: i-k-j with a fixed 4-thread pool, based on Assignment 3.
- Distributed1/2/4: i-k-j row chunks in 1, 2 or 4 separate local JVM workers invoked via Java RMI. Full B is sent to **every** worker; parts of A and C are partitioned by rows. All four worker JVMs remain running even for smaller process counts.

Local run environment: Windows 11; Java 21; Intel Core i5-10210U, 4 physical/8 logical cores, 7.72 GiB RAM (hardware details reused from Assignment 1 on the same laptop). Windows default affinity; no third-party numerical library threads. Run with only one physical laptop.

## Measurement boundaries

- `end_to_end_ms`: per multiplication call, includes result allocation, local job submission, RMI invocation, serialization and deserialization, compute and result collection. **Excludes** input generation, initial checks, warmups, RMI registry and process startup.
- Worker `compute_ms`: measured _inside each worker_ around its matrix kernel only. Neither it nor the difference from end-to-end time directly isolates IPC/network time.
- Communication: `estimated_payload_sent_bytes` and `estimated_payload_return_bytes` are **arithmetic estimates of long values**. They are **not actual serialized bytes or measured network traffic**.
- Memory: coordinator `coordinator_heap_used_mib` and worker `worker_heap_used_mib` are **JVM heap-used snapshots** at particular instants, not peak resident memory, nor complete multi-process consumption. These numbers must not be added as if they were synchronized peaks.
- Startup: 2680.196 ms for the four local worker JVMs, recorded separately and excluded from execution time.
- Limits: 256 MiB budget for three primitive n×n numeric payloads; 30s runtime limit checked **after** a multiplication, not an active timeout. Largest tested n = 768; no over-budget runs.

Methodology differences matter: i-j-k is much slower than i-k-j at the larger sizes, so speedup over BasicSequential reflects algorithm _and_ deployment differences. The more relevant comparison for process overhead is against Parallel4, which shares the i-k-j loop, although it is a thread implementation rather than process RMI.

## Prior work and AI-use note

Previous coursework: https://github.com/marcelakuczynska/BigData-Assignment1 , https://github.com/marcelakuczynska/BigData-Assignment2 and https://github.com/marcelakuczynska/BigData-Assignment3 .

ChatGPT helped with Java code preparation and debugging, data checking, plotting, and report editing. The benchmark was run on the student's laptop; all times and observations in this repository come from the supplied CSV records.
