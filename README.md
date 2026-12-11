# Distributed IoT Sensor Analytics

A Python-based distributed processing system that processes synthetic and recorded environmental sensor data and distributes analytics tasks across multiple worker processes using a central coordinator.

The project explores core distributed systems concepts, including TCP communication, dynamic task scheduling, concurrent execution, worker failure recovery, persistent state management, scalability and coordinator overhead.

## Overview

A central coordinator receives batches of sensor readings, generates independent analytics tasks, assigns them to available workers, tracks execution status, handles worker disconnections and collects completed results.

The system supports both synthetic sensor simulation and historical environmental data replay.

A Streamlit dashboard provides a read-only view of worker status, task progress and benchmark results.

## Architecture

```mermaid
flowchart TD
    A[Sensor Simulator] -->|Synthetic batches| B[Coordinator]
    H[Historical Dataset Replay] -->|Recorded sensor batches| B

    B --> C[Task Queue]
    C --> D[Worker 001]
    C --> E[Worker 002]
    C --> I[Worker N]

    D -->|Task results| B
    E -->|Task results| B
    I -->|Task results| B

    B --> F[Persistent Task Records]
    F --> G[Streamlit Dashboard]
    B -->|Worker status and benchmark data| G

    D -. Worker failure .-> B
    B -. Task reassignment .-> E
```

### Main Components

| Component | Responsibility |
|---|---|
| Sensor Simulator | Generates and submits synthetic sensor readings. |
| Dataset Replay | Loads and submits recorded environmental sensor readings. |
| Coordinator | Manages worker connections, task scheduling, execution state, persistence and recovery. |
| Workers | Execute assigned analytics operations and return results. |
| Streamlit Dashboard | Displays worker status, task progress and benchmark information. |

## Key Features

- **Distributed task execution:** Multiple worker processes execute independent analytics tasks concurrently.
- **TCP communication:** Workers and coordinator exchange JSON messages using four-byte length-prefixed framing.
- **Dynamic worker registration:** Workers register independently using configurable identifiers.
- **Task scheduling:** Pending tasks are assigned to registered and available workers.
- **Worker failure handling:** Unfinished tasks are returned to the pending queue when a worker disconnects or times out.
- **Recovery:** Persisted unfinished tasks can be recovered following coordinator restart.
- **Task tracking:** Task records maintain execution status, worker assignment, results and task duration.
- **Performance benchmarking:** Measures scalability, throughput, workload arrival-rate constraints and persistence overhead.
- **Live monitoring:** A Streamlit dashboard displays operational state and benchmark results.

## Analytics Operations

Each sensor batch generates two independent analytics tasks.

### Synthetic Sensor Data

**Temperature Statistics**

- Number of readings
- Minimum temperature
- Maximum temperature
- Average temperature

**Anomaly Detection**

Identifies readings meeting either configured threshold:

- Temperature ≥ 40
- Humidity ≥ 90

### Recorded Environmental Sensor Data

**Environmental Statistics**

- Minimum, maximum and average temperature
- Minimum, maximum and average humidity
- Minimum, maximum and average light intensity
- Minimum, maximum and average CO₂ concentration
- Occupancy percentage

**Environmental Threshold Analysis**

- High-temperature readings
- Low- and high-humidity readings
- Elevated CO₂ readings
- Elevated CO₂ readings during occupied periods

The configured thresholds are illustrative and are not intended as validated environmental safety standards.

## Performance Evaluation

### Experiment 1 — Workload Arrival Rate

The initial experiments investigated how sensor batch submission rates affect worker utilization and overall throughput.

The results demonstrated that increasing the number of workers does not necessarily improve throughput when incoming work is insufficient to keep them occupied.

### Experiment 2 — Worker Scalability

A controlled experiment evaluated one to four workers using 20 analytics tasks and an artificial processing delay of one second per task.

| Workers | Execution Time | Throughput | Speedup |
|---|---:|---:|---:|
| 1 | 20.249 s | 0.988 tasks/s | 1.00× |
| 2 | 10.129 s | 1.975 tasks/s | 2.00× |
| 3 | 7.086 s | 2.823 tasks/s | 2.86× |
| 4 | 5.112 s | 3.912 tasks/s | 3.96× |

The four-worker configuration achieved approximately **3.96× speedup**, demonstrating near-linear scaling under the controlled workload.

These results demonstrate concurrent execution under a delay-dominated workload rather than equivalent acceleration of the underlying analytics computations.

### Experiment 3 — Real-World Sensor Data

The system was evaluated using the [UCI Occupancy Detection dataset](https://archive.ics.uci.edu/dataset/357/occupancy-detection), containing recorded temperature, humidity, light, CO₂ and occupancy measurements.

| Parameter | Configuration |
|---|---:|
| Sensor readings | 20,560 |
| Batch size | 500 |
| Total batches | 42 |
| Analytics tasks | 84 |
| Workers | 4 |
| Artificial processing delay | 0 s |
| Completed tasks | 84 |

All expected analytics tasks were completed successfully. However, the execution time revealed substantial system overhead, motivating further investigation.

### Experiment 4 — Coordinator Bottleneck Analysis

The coordinator was instrumented to measure the cumulative time spent persisting task records.

| Metric | Result |
|---|---:|
| Benchmark duration | 36.783 s |
| Tasks completed | 84 |
| Throughput | 2.284 tasks/s |
| Persistence operations | 210 |
| Total persistence time | 36.9581 s |
| Average persistence operation | 176 ms |

**Key finding:** Synchronous full-state JSON persistence was identified as the dominant coordinator bottleneck.

The coordinator repeatedly serializes and rewrites the entire task record whenever task state changes. These operations block the coordinator's network event loop, delaying task assignments and result handling.

Total persistence time slightly exceeds the benchmark duration because the final persistence operation occurs after the recorded benchmark end timestamp.

Incremental database persistence is proposed as a potential architectural improvement but has not been implemented or evaluated.

Detailed experimental methodology, results and limitations are available in [experiments.md](experiments.md).

## Reliability Testing

The project was tested under worker disconnection and coordinator restart scenarios.

The worker-disconnection experiment demonstrated that the coordinator could detect a disconnected worker, return its unfinished task to the pending queue and reassign the task to another available worker.

A separate startup test demonstrated recovery of persisted unfinished work following coordinator restart.

Supporting screenshots and implementation details are available in the technical documentation.

## Technologies Used

- Python
- TCP sockets
- JSON
- Struct-based message framing
- Selectors for coordinator-side network event handling
- Streamlit for dashboard visualisation
- File-based JSON persistence
- Linux

## Project Structure

```text
distributed-iot-sensor-analytics/
│
├── coordinator.py
├── worker.py
├── sensor_simulator.py
├── dataset_replay.py
├── dashboard.py
├── requirements.txt
│
├── datasets/
│   └── occupancy/
│
├── README.md
├── experiments.md
│
├── docs/
│   └── project_documentation.pdf
│
└── screenshots/
    ├── two_worker_execution.png
    ├── worker_failure.png
    ├── task_reassignment.png
    ├── successful_completion.png
    └── benchmark_results.png
```

Runtime files such as `task_record.json` and `benchmark_summary.json` store task state and benchmark results.

## Running the Project

### Prerequisites

- Python 3
- Linux or a compatible development environment

The coordinator, workers and sensor scripts use Python's standard library.

Dashboard dependencies can be installed using:

```bash
python -m pip install -r requirements.txt
```

### 1. Start the Coordinator

Open a terminal in the project directory:

```bash
echo '{}' > task_record.json
rm -f benchmark_summary.json
python3 coordinator.py
```

Resetting the task record removes previous execution state. Back up existing results if required. Do not reset the task record when testing startup recovery.

### 2. Start the Workers

In a separate terminal:

```bash
for i in 001 002 003 004; do
    WORKER_ID=$i TEST_DELAY=1 python3 worker.py &
done
wait
```

The number of workers can be adjusted by modifying the list of worker identifiers.

### 3. Run the Synthetic Workload

In another terminal:

```bash
BATCH_INTERVAL=0 MAX_BATCHES=10 BATCH_SIZE=20 python3 sensor_simulator.py
```

This submits 200 synthetic sensor readings and generates 20 analytics tasks.

### 4. Run the Recorded Dataset Workload

Download the [UCI Occupancy Detection dataset](https://archive.ics.uci.edu/dataset/357/occupancy-detection).

Place the extracted files in:

```text
datasets/occupancy/
├── datatraining.txt
├── datatest.txt
└── datatest2.txt
```

Stop previous processes and restart the coordinator with an empty task record.

Start workers without artificial processing delays:

```bash
for i in 001 002 003 004; do
    WORKER_ID=$i TEST_DELAY=0 python3 worker.py &
done
wait
```

Run the dataset replay script:

```bash
python3 dataset_replay.py
```

### 5. Open the Dashboard (Optional)

```bash
streamlit run dashboard.py
```

The dashboard displays worker availability, task execution progress, completed tasks and benchmark information.

Keep the dashboard closed during controlled performance benchmarks to avoid introducing additional file-reading overhead.

## Limitations and Future Work

- All experiments were conducted using independent processes on a single machine with loopback TCP communication.
- Synthetic scalability results depend on artificial processing delays.
- Real-world data is replayed from historical recordings rather than collected from live physical sensors.
- Synchronous JSON persistence introduces substantial coordinator overhead.
- Incremental database persistence remains a proposed optimization.
- A performance advantage over direct sequential analytics has not been established.
- Experiments do not evaluate physical network latency, bandwidth constraints or production-scale workloads.
- Further repeated trials are required to establish statistical consistency.

## Project Documentation

- [Experimental Evaluation](experiments.md) — Experimental configurations, benchmark results, bottleneck analysis and interpretation.
- [Technical Documentation](project_documentation.pdf) — System architecture, communication protocol, task lifecycle, reliability testing and supporting screenshots.

## Purpose

This project was developed to investigate practical distributed systems concepts through the implementation and empirical evaluation of a coordinator–worker architecture, with particular emphasis on scalability, reliability and the relationship between parallel execution and coordination overhead.

## Docker Implementation

The distributed analytics system was containerized using Docker to enable reproducible deployment and isolated execution of its components.

- Built four Docker images for the coordinator, worker, sensor simulator and Streamlit dashboard.
- Deployed five containers, with two workers instantiated from the same image.
- Configured a user-defined bridge network with DNS-based service discovery.
- Externalized service addresses, worker identities and storage paths using environment variables.
- Implemented persistent storage using a shared named volume, with read-only access for the dashboard.
- Published the dashboard port for host-side access while keeping internal services within the Docker network.
- Verified inter-container communication, distributed task execution and dashboard accessibility.

### Containerized Benchmark

| Metric | Result |
|---|---:|
| Workers | 2 |
| Tasks completed | 20 |
| Execution time | 10.104 s |
| Throughput | 1.979 tasks/s |
| Average task duration | 1.0063 s |
| Tasks per worker | 10 |

The benchmark uses a controlled synthetic workload with artificial processing delays.

For detailed configuration and deployment instructions, refer to [Docker Implementation](Docker_Implementation.pdf).
