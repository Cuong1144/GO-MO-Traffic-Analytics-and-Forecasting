# GO-MO · Traffic Analytics and Forecasting for Madrid

[Tiếng Việt](README.vi.md) · [Architecture](PHAN_RA_KIEN_TRUC_GO_MO.md) · [Dashboard setup](V2_CA_NHAN.md)

GO-MO processes Madrid traffic sensor data, forecasts flow and occupancy three hours ahead, and checks hourly batch totals against minute-by-minute statistics before publishing results.

## How it works

![GO-MO Lambda V2 routes raw Kafka readings to storage and cleaning. The cleaned stream feeds minute statistics and 15-minute windows shared by forecasting and batch analytics.](docs/images/architecture-v2.svg)

1. **Capture and clean.** [Kafka consumers](lambda2/p8/e2e/live.py) archive simulated readings in HDFS and independently validate the same events.
2. **Aggregate.** [Stream processing](lambda2/p8/e2e/stream.py) updates minute statistics and builds 15-minute windows shared by two independent paths.
3. **Forecast.** [SparseGWN-STID](M10/README.md) uses 12 windows across 4,439 sensors to predict the next 12 intervals.
4. **Reconcile.** [Scheduled Hive jobs](lambda2/p8/e2e/batch.py) aggregate the windows by hour. The [dashboard](lambda2/p8/e2e/dashboard.py) keeps the last verified results available during each run.

## Results

| Evaluation | Result |
| --- | --- |
| [System replay](benchmarks/README.md) | Median **619.9 s** per 799,020 simulated readings over five completed local runs. All 15 hourly checks matched. Final Kafka lag was zero in each run. |
| [Offline forecast](benchmarks/m10/README.md) | March–April 2024 MAE was **45.15 vehicles/h** for flow and **1.89 percentage points** for occupancy. The best statistical baselines scored 70.78 and 2.33 respectively. |

The replay measures a fixed workload. One failed attempt was excluded. Forecast accuracy was evaluated separately on historical [GO-MO data](https://huggingface.co/datasets/dmariaa70/GO-MO) (CC BY 4.0).

[Source guide](lambda2/README.md) · [Tests by component](tests/README.md)

## Verify the replay report

From the repository root with Python 3.10+, check the [published CSV](benchmarks/runs.csv), report and chart without starting services.

```bash
python -B -m unittest discover -s tests/cleanlab -p test_benchmark_v2.py
```

Run `python gomo.py` to open the [dashboard](gomo.py) on a provisioned Windows/WSL2 machine with `GO-MO-R1-LAB`. Source CSVs, WSL disks and private run logs are excluded from Git. [V1](PHAN_RA_KIEN_TRUC_GO_MO_V1.md) is retained for fallback.
