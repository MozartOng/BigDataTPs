# TP06 - Real-Time Data Processing with Spark Structured Streaming and Flink SQL

Module: Big Data Analytics - Master 2 IA & Data Science, University of Eloued (2026/2027)

A synthetic smart-campus stream of check-in events goes through Kafka (from TP05) and is processed by Spark Structured Streaming (counts per department per event-time window, late check-in alerts). A Flink SQL query shows the same analysis in Flink.

## Versions used (fill in before submitting)

| Component | Version |
|---|---|
| Python | 3.10+ (write yours here) |
| Spark / PySpark | 3.5.3 |
| Scala (Kafka connector) | 2.12 |
| Kafka connector package | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` |
| Kafka (TP05 container `tp05-kafka`) | write yours here |
| Java | write yours here |
| Flink (optional) | not used / write yours here |

## Project structure

```
tp06-stream-processing/
├── producer.py          # sends synthetic events to Kafka
├── spark_stream.py      # Spark Structured Streaming application
├── requirements.txt
├── flink_window.sql     # Flink SQL event-time window + query analysis
├── REPORT.md            # short report (answers to the questions)
├── README.md
└── screenshots/
    ├── kafka_topic.png
    ├── producer_output.png
    ├── spark_output.png
    └── checkpoint_or_recovery.png
```

## Setup

1. Start the TP05 Kafka service (`docker compose up -d` in the TP05 folder).
2. Create the topic and check it:

```bash
docker exec -it tp05-kafka /opt/kafka/bin/kafka-topics.sh 
  --bootstrap-server localhost:9092 
  --create --if-not-exists --topic campus-events 
  --partitions 3 --replication-factor 1

docker exec -it tp05-kafka /opt/kafka/bin/kafka-topics.sh  --bootstrap-server localhost:9092 --describe --topic campus-events
 
```

3. Create the virtual environment and install the packages:

```bash
python -m venv .venv
# Windows PowerShell:  .venv\Scripts\Activate.ps1
# Linux/macOS:         source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Run

Terminal 1 - start Spark first:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 spark_stream.py
```

Terminal 2 - then send the events:

```bash
python producer.py
```

### Useful options

| Goal | Command |
|---|---|
| Late check-ins after 08:15 (Task 5) | `python producer.py --scenario morning` and `spark_stream.py --query late` |
| Counts and late alerts together | `spark_stream.py --query both` |
| Watermark dropping a very late event | `python producer.py --late-demo` |
| Experiment A (trigger) | `spark_stream.py --trigger "5 seconds" --tag expA` |
| Experiment B (2-minute window) | `spark_stream.py --window "2 minutes" --tag expB` |
| Experiment C (sliding window) | `spark_stream.py --window "2 minutes" --slide "1 minute" --tag expC` |
| Experiment D (2-minute watermark) | `spark_stream.py --watermark "2 minutes" --tag expD` |
| Experiment E (recovery) | run baseline, Ctrl+C, run the same command again (same checkpoint) |

(Prefix `spark_stream.py` with the full `spark-submit --packages ... ` command shown above.)
Each experiment uses its own `--tag`, because a checkpoint belongs to the query that created it.

## Timezone

The producer generates UTC timestamps. The campus is on UTC+1 (Africa/Algiers, no daylight saving), so the 08:15 limit is checked on campus local time: `from_utc_timestamp(event_ts, "Africa/Algiers")`.

## Troubleshooting (add your own problems here too)

- `kafka-python 2.0.2` can fail to import on Python 3.12 (`kafka.vendor.six.moves` error). Use Python 3.10 or 3.11, or a newer kafka-python release.
- `Failed to find data source: kafka` means the `--packages` option is missing or its Spark/Scala version does not match the installed Spark.
- `NoBrokersAvailable` means Kafka is not running or not reachable at `localhost:9092`.
- Spark needs a compatible Java (8, 11, 17 or 21 for Spark 3.5) and internet access the first time to download the connector package.
- If changing the window or watermark makes Spark complain about the checkpoint, use a new `--tag` (or delete that experiment's checkpoint folder).

## Cleanup

Ctrl+C the Spark app. Then in the TP05 folder: `docker compose down` (add `-v` only if you want to delete the Kafka data). Delete `./checkpoint` only after the recovery experiment.


### PS C:\Users\Aymen\Desktop\BigData\tp06-stream-processing> Set-ExecutionPolicy -Scope Process Bypass