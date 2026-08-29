import json
import time
from pathlib import Path
from kafka import KafkaProducer

PROJECT_ROOT = Path(__file__).resolve().parent.parent

STREAMING_DATA_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "streaming"
)

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "transactions_stream"

BATCH_DELAY_SECONDS = 2


def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value:
            json.dumps(value).encode("utf-8"),

        acks="all",
        retries=5,
        linger_ms=10,
        batch_size=32768,
        compression_type="gzip",
    )


def send_batch(producer, file_path):
    print("\n" + "=" * 60)
    print(f"Sending batch: {file_path.name}")
    print("=" * 60)

    records_sent = 0
    with open( file_path, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
                producer.send(
                    KAFKA_TOPIC,
                    value=record
                )
                records_sent += 1
            except json.JSONDecodeError as error:
                print(
                    f"Invalid JSON skipped: {error}"
                )

    producer.flush()
    print(
        f"Records sent: {records_sent}"
    )
    return records_sent


def main():
    print("=" * 60)
    print("STARTING KAFKA STREAMING PRODUCER")
    print("=" * 60)

    if not STREAMING_DATA_PATH.exists():
        raise FileNotFoundError(
            f"Streaming directory not found: "
            f"{STREAMING_DATA_PATH}"
        )

    batch_files = sorted(
        STREAMING_DATA_PATH.glob(
            "batch_*.json"
        )
    )

    if not batch_files:
        raise FileNotFoundError(
            "No streaming batch files found."
        )

    print(
        f"Streaming batches found: "
        f"{len(batch_files)}"
    )

    producer = create_producer()

    total_records = 0

    try:
        for batch_file in batch_files:
            records = send_batch(
                producer,
                batch_file
            )

            total_records += records

            print(
                f"Waiting {BATCH_DELAY_SECONDS} seconds..."
            )

            time.sleep(
                BATCH_DELAY_SECONDS
            )
    finally:
        producer.flush()
        producer.close()

    print("\n" + "=" * 60)
    print("KAFKA PRODUCER COMPLETED")
    print("=" * 60)

    print(
        f"Total records sent: {total_records}"
    )

    print(
        f"Kafka topic: {KAFKA_TOPIC}"
    )

    print("=" * 60)


if __name__ == "__main__":
    main()