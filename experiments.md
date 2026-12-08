# Experimental Evaluation

## 1. Objectives

The experiments evaluate the coordinator–worker system in terms of workload arrival rate, worker scalability, load distribution and coordination overhead. Both synthetic sensor readings and recorded environmental sensor data are used.

## 2. Experimental environment

- Python processes on a single machine running Ubuntu Linux (WSL).
- TCP communication over the loopback interface.
- Central coordinator with dynamic worker registration and task scheduling.
- Synchronous JSON-based task persistence.
- Two independent analytics tasks per sensor batch.
- Fresh task records for each benchmark configuration.

The benchmark duration measures elapsed time from acceptance of the first batch to receipt of the final task result. Average task duration includes coordinator-side persistence, communication, scheduling and result handling; it is not pure worker computation time. The five-second reporting quiet period is excluded.

## 3. Experiment 1 — Effect of workload arrival rate

### Configuration

- 10 synthetic batches, 20 readings per batch (200 readings total).
- 20 analytics tasks, four workers.
- One-second artificial processing delay per task.
- Compare paced submission with continuous submission (zero configured interval).

| Submission configuration | Duration (s) | Throughput (tasks/s) | Average task duration (s) |
|---|---:|---:|---:|
| Initial paced submission | 10.038 | 1.992 | 1.0130 |
| Zero submission interval | 5.112 | 3.912 | 1.0134 |

The initial run is consistent with the simulator's original one-second batch interval, although the exact launch configuration was not retained. With two tasks generated per batch, paced submission can limit the amount of work available to four workers. Removing the configured interval increased observed throughput by approximately 96.4% and reduced elapsed time by 49.1%, while average task duration remained almost unchanged.

This suggests that workload availability, not just worker count, influences achievable throughput. The exact initial submission setting should be verified before treating this as a strictly controlled comparison.

## 4. Experiment 2 — Worker scalability

### Configuration

- Same synthetic workload: 200 readings, 20 tasks.
- Zero configured batch submission interval.
- One-second artificial processing delay per task.
- One, two, three and four worker processes.

| Workers | Duration (s) | Throughput (tasks/s) | Average task duration (s) | Speedup | Parallel efficiency |
|---:|---:|---:|---:|---:|---:|
| 1 | 20.249 | 0.988 | 1.0075 | 1.00x | 100.0% |
| 2 | 10.129 | 1.975 | 1.0079 | 2.00x | 100.0% |
| 3 | 7.086 | 2.823 | 1.0085 | 2.86x | 95.3% |
| 4 | 5.112 | 3.912 | 1.0134 | 3.96x | 99.0% |

Speedup = single-worker duration / multi-worker duration.

Parallel efficiency = speedup / worker count × 100%.

Four workers reduced execution time by approximately 74.8%. The three-worker configuration requires at least seven rounds to complete 20 equal-duration tasks, which helps explain its lower efficiency. The four-worker run distributed five tasks to each worker.

The results demonstrate concurrent execution and near-linear scaling for this delay-dominated workload. They do not establish equivalent speedup for CPU-bound analytics or across physical machines.

## 5. Experiment 3 — Real-world sensor workload

### Dataset

[UCI Occupancy Detection](https://archive.ics.uci.edu/dataset/357/occupancy-detection)

The dataset contains 20,560 recorded environmental observations across `datatraining.txt`, `datatest.txt` and `datatest2.txt`, including temperature, humidity, light, CO2, humidity ratio, timestamps and occupancy labels. The observations are replayed as historical sensor data, not collected from live devices.

### Configuration

- All three dataset files replayed using `dataset_replay.py`.
- Batch size: 500 readings; 42 batches expected (41 full batches and one partial batch of 60).
- Two tasks per batch: 84 tasks.
- Four workers; artificial delay disabled; no configured submission delay.
- One persistent TCP connection for dataset submission.

### Analytics

- Environmental statistics: minimum, maximum and mean temperature, humidity, light and CO2; occupancy percentage.
- Threshold analysis: counts of high temperature, low/high humidity, elevated CO2 and elevated CO2 during occupied observations.

Thresholds are illustrative, not validated environmental safety standards. Results are calculated per batch; dataset-wide aggregation and independent numerical validation are outside this evaluation.

### Results

| Metric | Result |
|---|---:|
| Tasks completed | 84 |
| Benchmark duration | 32.810 s |
| Throughput | 2.560 tasks/s |
| Average task duration | 1.0709 s |
| Worker 001 completions | 21 |
| Worker 002 completions | 21 |
| Worker 003 completions | 21 |
| Worker 004 completions | 21 |

All expected tasks completed and were evenly distributed in this run. Despite disabling artificial delay, execution remained relatively slow for lightweight analytics. This motivated investigation of coordinator overhead rather than additional worker scaling tests.

## 6. Experiment 4 — Persistence overhead investigation

### Methodology

The coordinator's task-record writes were consolidated into `save_task_record()`. Each call was timed using `time.perf_counter()`, covering opening the file, serializing the complete task dictionary, writing and closing the file. Total elapsed persistence time and operation count were accumulated.

The same real-world workload was replayed with four workers and zero artificial delay.

| Metric | Result |
|---|---:|
| Tasks completed | 84 |
| Benchmark duration | 36.783 s |
| Throughput | 2.284 tasks/s |
| Average task duration | 1.2039 s |
| Persistence operations | 210 |
| Total persistence time | 36.9581 s |
| Average persistence operation | 0.1760 s |

Worker completions: 001: 20, 002: 22, 003: 22, 004: 20.

### Persistence operation breakdown

| Operation | Count |
|---|---:|
| Batch creation | 42 |
| Task assignment | 84 |
| Task completion | 84 |
| Total | 210 |

### Findings

The coordinator rewrites the entire task record on each state change, including previously stored sensor readings. As the workload grows, each full-state serialization becomes more expensive. These synchronous operations block the coordinator's event loop, delaying network event handling and task scheduling.

For fixed-size batches and a constant number of tasks per batch, cumulative full-state serialization work grows approximately quadratically with the number of batches when records are retained.

The measured persistence time is approximately the entire benchmark duration, identifying synchronous full-state JSON persistence as the dominant observed coordinator bottleneck. Persistence time slightly exceeds the benchmark duration because the final task-record write occurs after the recorded completion timestamp. Consequently, an exact percentage of runtime cannot be calculated from these measurements.

The persistence timer measures serialization and file-operation overhead together, not physical disk latency alone. Worker computation and network overhead were not independently measured.

### Proposed improvement

Use incremental task persistence, for example SQLite with individual task-row updates, rather than repeatedly serializing all task inputs and results. This could reduce coordinator overhead while retaining task recovery. This optimization was not implemented or benchmarked.

## 7. Limitations

- All components run on one machine; physical network latency and bandwidth constraints were not evaluated.
- The synthetic workload uses artificial waiting, not representative CPU-intensive computation.
- Each reported configuration is an individual observed run, not a statistical average of repeated trials.
- The real-world workload has no direct sequential analytics baseline or worker-count sweep; no real-world speedup is claimed.
- Persistence measurements and benchmark duration have slightly different timing boundaries.
- The dataset replay demonstrates historical-data processing, not live IoT deployment or occupancy prediction.

## 8. Reproducing the experiments

Stop all previous coordinator and worker processes before resetting the task record. The following commands delete previous benchmark state; back up any results you wish to retain.

### Terminal 1 — Coordinator

```bash
echo '{}' > task_record.json
rm -f benchmark_summary.json
python3 coordinator.py
```

### Terminal 2 — Workers

```bash
for i in 001 002 003 004; do
    WORKER_ID=$i TEST_DELAY=1 python3 worker.py &
done
wait
```

For the scalability experiment, use only the required worker IDs. For real-world experiments, change `TEST_DELAY=1` to `TEST_DELAY=0`.

### Terminal 3 — Synthetic workload

```bash
BATCH_INTERVAL=0 MAX_BATCHES=10 BATCH_SIZE=20 python3 sensor_simulator.py
```

For a paced comparison, set `BATCH_INTERVAL=1`.

### Terminal 3 — Real-world workload (alternative)

Place the three UCI dataset files in `datasets/occupancy/`, then run:

```bash
BATCH_SIZE=500 python3 dataset_replay.py
```

Wait for the final benchmark output. Keep the dashboard closed for controlled timing comparisons. Persistence metrics are available in the instrumented coordinator's terminal output.

## 9. Conclusion

The synthetic experiments demonstrate dynamic task distribution and concurrent execution, with a measured 3.96x speedup using four workers under a controlled delayed workload. Historical environmental data replay demonstrates completion of a larger, non-synthetic workload and exposes the limitations of centralized synchronous persistence. The investigation highlights that distributed processing performance depends not only on worker parallelism but also on workload arrival rate, coordination and state-management overhead.
