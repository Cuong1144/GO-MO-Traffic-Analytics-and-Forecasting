# GO-MO · Traffic Analytics and Forecasting for Madrid

[Tiếng Việt](README.vi.md) · [Architecture](#architecture) · [Benchmarks](#system-benchmarks) · [Verify the results](#verify-the-results) · [Run the dashboard](#run-the-dashboard)

GO-MO is a personal data engineering project that combines minute-by-minute traffic monitoring, network-wide forecasting, and hourly batch analytics. It checks whether the streaming and batch paths agree before publishing a new set of results.

**Lambda V2** processed **799,020 simulated readings from 4,439 Madrid sensor IDs** in a median of **10 minutes 20 seconds** across five completed local replays. All 15 hourly comparisons matched, and every run finished with zero Kafka consumer lag.

## Architecture

![GO-MO Lambda V2 routes raw Kafka readings to storage and cleaning. The cleaned stream feeds minute statistics and 15-minute windows shared by forecasting and batch analytics.](docs/images/architecture-v2.svg)

The key design choice is to **share the 15-minute aggregates while keeping forecasting and batch scheduling independent**. Both consumers see the same input. A slow model prediction does not block the batch scheduler.

| Path | How it works | Implementation |
| --- | --- | --- |
| Ingestion | M13 replays simulated readings through Kafka. G01 journals the raw events in SQLite and archives them in HDFS. G02 independently validates and cleans the same stream. | [Ingestion](lambda2/p8/e2e/ingest.py) · [Cleaning](lambda2/p8/e2e/cleaner.py) |
| Stream processing | G03 updates rolling statistics every minute (W1). G04 creates non-overlapping 15-minute aggregates (W2). | [Windows](lambda2/p8/e2e/stream.py) · [Rolling state](lambda2/p3/ring.py) |
| Forecasting | G05 assembles 12 consecutive W2 frames across all sensors (W3). SparseGWN-STID predicts traffic flow and occupancy for 12 future steps. G06 prepares the results for serving while G07 archives them in HDFS and Hive. | [Forecast routing](lambda2/p8/e2e/bus.py) · [Archive](lambda2/p8/e2e/archive.py) |
| Batch analytics | G08 records which frames, offsets, and sensor catalog are ready. A systemd timer triggers M07 to run the batch workflow using ORC and Hive SQL. M08 verifies the results. | [Scheduler](lambda2/p8/e2e/timer.py) · [Batch jobs](lambda2/p8/e2e/batch.py) |
| Serving | M11 compares each hourly result with 60 minutes of streaming data. The detailed view keeps the previous verified release available while the next one is processed. | [Publication checks](lambda2/p8/e2e/dashboard.py) · [Dashboard](gomo.py) |
| Monitoring | M17 tracks committed offsets, lag, and batch state across eight consumer groups, each reading three partitions. | [Kafka routes](lambda2/p8/e2e/live.py) · [Acceptance checks](lambda2/p8/e2e/acceptance.py) |

[Full architecture diagram](docs/images/architecture-v2.svg) · [Module breakdown and data contracts (Vietnamese)](PHAN_RA_KIEN_TRUC_GO_MO.md)

## System benchmarks

Each run replayed **180 minutes of simulated data** using the same sensor ordering and model checkpoint. The five completed runs were recorded on December 23–24, 2026, in a local Windows/WSL2 environment.

| Metric | Result | Measurement |
| --- | ---: | --- |
| Elapsed time | **619.9 s** | Median from the first recorded milestone through final verification |
| Effective throughput | **1,289 records/s** | Median of input records divided by elapsed time per run |
| M11 API latency | **30.41 ms** | Median of five per-run p95 values, 30 local reads per run with up to three concurrent threads |
| Model inference | **842.6 ms** | Median time for one network-wide prediction call |
| Forecast output | **53,268 points/run** | 4,439 sensors × 12 future steps |
| Batch completion | **20/20 jobs** | Three hourly jobs and one summary job per run |
| Hourly reconciliation | **15/15 matched** | Zero difference between the compared streaming and batch totals |
| Final Kafka lag | **0 in all five runs** | All 24 monitored consumer-group partition offsets caught up |

![Elapsed times for five GO-MO replays range from 577.6 to 1,062.7 seconds. The median is 619.9 seconds.](docs/images/timings-v2.svg)

The bars show time between recorded milestones, including waits. The slowest run spent 238.7 seconds running batch jobs, compared with a median of 74.3 seconds. Its model inference took just 786.4 ms. Batch scheduling and processing are worth profiling before optimizing inference.

**Scope and limitations.** These measurements describe a fixed replay workload. They do not establish maximum sustained throughput, live sensor availability, or prediction accuracy. The sample includes five completed runs with full logs. An earlier failed attempt was retried and excluded from the timing summary. The elapsed times exclude WSL startup and queueing before the first milestone.

**Cold-start check.** With the previous staging environment removed and V1 stopped, V2 restored the preceding release and published run `e2e4355`. The dashboard status endpoint returned HTTP 503 during the first three polls while waiting for data, then recovered. The M11 latency benchmark measures a separate API.

[Raw benchmark table (CSV)](benchmarks/runs.csv) · [Timing chart](docs/images/timings-v2.svg) · [Methodology and per-run results (Vietnamese)](benchmarks/README.md)

## Verify the results

### From a Git clone

Run the following command from the repository root with Python 3.10 or later. It uses only the standard library and requires no running services.

```bash
python -B -m unittest discover -s tests/cleanlab -p test_benchmark_v2.py
```

The tests recompute rates and totals from the CSV and check the published benchmark report and chart. To inspect individual runs, open [runs.csv](benchmarks/runs.csv).

### With the original run logs

If the five local run directories are available under `tests/runtime/lab/`, run the [offline verifier](tests/cleanlab/benchmark_v2.py) to check the recorded offsets, model checkpoint, timestamps, and batch results against the benchmark artifacts.

```bash
python -B tests/cleanlab/benchmark_v2.py
```

## Run the dashboard

The dashboard requires Windows, Python, WSL2, and a provisioned `GO-MO-R1-LAB` distribution with the V2 services, data, and model artifacts installed. The WSL disk image and private run logs are excluded from Git. A fresh clone is sufficient for the public benchmark checks above.

From the repository root in PowerShell, start the local dashboard and keep the terminal open.

```powershell
python gomo.py
```

| Local page | What to look for |
| --- | --- |
| [Live dashboard](http://127.0.0.1:28888/) | Sensor 1001, minute windows, Kafka lag, and batch progress. The page refreshes every three seconds. |
| [Verified results](http://127.0.0.1:28888/details) | Published readings, forecasts, and hourly comparisons. |
| [Runtime status](http://127.0.0.1:28888/api/runtime) | The active job, processing stage, and published stream ID. |

The default command opens the viewer without submitting a new replay. During a run, the live dashboard and verified results may show different stream IDs. See the [operations guide (Vietnamese)](V2_CA_NHAN.md) for replay instructions and disk requirements.

## Data and project history

The [GO-MO dataset](https://huggingface.co/datasets/dmariaa70/GO-MO) provides Madrid traffic data and sensor metadata under CC BY 4.0. The benchmark uses simulated minute readings for the model's sensor IDs. See [data preparation](M01/README.md) and [forecasting artifacts](model_du_bao/) for details.

V2 is the default for this project. The [V1 architecture](PHAN_RA_KIEN_TRUC_GO_MO_V1.md) and [legacy setup instructions](README.vi.md#chuẩn-bị-dữ-liệu-và-chạy-v1-dự-phòng) remain available for fallback. The separate [Graph WaveNet recovery workflow](M09/README.md) was outside the scope of this benchmark.
