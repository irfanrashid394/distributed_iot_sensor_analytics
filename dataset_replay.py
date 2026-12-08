import csv
import json
import socket
import struct
import os

HOST = os.getenv("COORDINATOR_HOST", "127.0.0.1")
PORT = int(os.getenv("COORDINATOR_PORT", "5000"))

DATASET_DIR = "datasets/occupancy"

DATASET_FILES = [
    "datatraining.txt",
    "datatest.txt",
    "datatest2.txt"
]

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))


def load_readings():
    readings = []

    for filename in DATASET_FILES:

        path = os.path.join(DATASET_DIR, filename)

        with open(path, newline="") as file:
            reader = csv.reader(file)
            next(reader)

            count = 0

            for row in reader:
                if not row or not any(row):
                    continue

                readings.append({
                    "sensor_id": "room_001",
                    "timestamp": row[1],
                    "temperature": float(row[2]),
                    "humidity": float(row[3]),
                    "light": float(row[4]),
                    "co2": float(row[5]),
                    "humidity_ratio": float(row[6]),
                    "occupancy": int(row[7])
                })

                count += 1

            print(f"Loaded {filename}: {count} readings")

    return readings


def send_message(sock, message):
    payload = json.dumps(message).encode("utf-8")
    header = struct.pack(">I", len(payload))
    sock.sendall(header + payload)


def main():
    readings = load_readings()
    batch_id = 0

    with socket.create_connection((HOST, PORT)) as sock:

        for start in range(0, len(readings), BATCH_SIZE):

            batch = readings[start:start + BATCH_SIZE]
            batch_id += 1

            send_message(sock, {
                "type": "SENSOR_BATCH",
                "batch_id": f"occupancy_{batch_id}",
                "readings": batch
            })

        send_message(sock, {
            "type": "SIMULATION_DONE"
        })

    print("\n========== DATASET SUBMISSION ==========")
    print(f"Total readings: {len(readings)}")
    print(f"Total batches: {batch_id}")
    print(f"Expected analytics tasks: {batch_id * 2}")


if __name__ == "__main__":
    main()
