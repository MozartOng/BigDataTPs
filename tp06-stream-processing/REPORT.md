# TP06 Report - Real-Time Processing with Spark Structured Streaming and Flink

Name: ______________  Group: ______________  Date: ______________

> Draft: the conceptual answers are written for you, but every line marked **[FILL IN]** must come from your own runs. Re-read the answers and rewrite them in your own words before submitting.

## 1. Configuration used

- Python: [FILL IN] / PySpark 3.5.3 / Java: [FILL IN]
- Spark connector: `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` (Scala 2.12)
- Kafka: TP05 container `tp05-kafka` on `localhost:9092`, topic `campus-events` with 3 partitions, replication factor 1
- Flink: [FILL IN: not run, query analysis only / version]
- OS: [FILL IN]

## 2. Task results

### Task 1-3: topic, producer, Spark output
Screenshots: `screenshots/kafka_topic.png`, `screenshots/producer_output.png`, `screenshots/spark_output.png`.
Observed: [FILL IN: which windows and department counts Spark printed, e.g. Computer Science = 2 in the first window].

### Task 4: experiments

| Exp. | Change | Observed result [FILL IN] | Explanation |
|---|---|---|---|
| A | `processingTime='5 seconds'` | [FILL IN] | A trigger only says how often Spark starts a micro-batch. An event waits for the next trigger and then for the batch to finish, so its delay is anywhere between ~0 and 5 s plus processing time, never exactly 5 s. |
| B | window `2 minutes` | [FILL IN] | Wider windows group more events together, so there are fewer output rows with larger counts (events from two former 1-minute windows merge into one). |
| C | `window(event_ts, '2 minutes', '1 minute')` | [FILL IN] | Windows overlap (each starts 1 minute after the previous one and lasts 2 minutes), so an event falls inside two windows and is counted in both. |
| D | watermark `2 minutes` | [FILL IN] | A longer watermark accepts later events and keeps state longer, but a window is finalized (and its state released) later. It trades completeness against latency and memory. |
| E | Ctrl+C then restart, same checkpoint | [FILL IN: e.g. Spark resumed from the saved offsets, did not reprocess old events] | The checkpoint stores the read offsets and the aggregation state, so the query continues where it stopped. |

Screenshots: `screenshots/checkpoint_or_recovery.png` plus [FILL IN: one more experiment screenshot].

### Task 5: late check-ins
Rule: a check-in is late when its campus local time is after 08:15:00. The producer sends UTC; the campus is UTC+1 (Africa/Algiers), so the code converts with `from_utc_timestamp(event_ts, "Africa/Algiers")` before comparing. Run with `python producer.py --scenario morning` so some events fall after 08:15.
Output: [FILL IN: students listed, e.g. S411 Computer Science].

Why event time and not arrival time: a scanner event can be delayed by the network, buffering or a Kafka/Spark backlog. A student who scanned at 08:10 but whose event arrives at 08:20 must not be marked late; the time that matters for the business rule is when the check-in happened.

### Task 6: Flink SQL analysis
1. Event time is the `event_ts` column (derived from `eventTime`).
2. The watermark declaration `event_ts - INTERVAL '30' SECOND` says events may be up to 30 s out of order; Flink advances event-time progress to the latest `event_ts` minus 30 s and closes windows once the watermark passes their end.
3. Each tumbling window lasts 1 minute.
4. `window_start` and `window_end` identify the interval a count belongs to, making results readable and usable by dashboards or joins.

## 3. Answers to the questions

**1. Kafka's role vs Spark/Flink's role.** Kafka transports and stores events: a durable, partitioned, replayable log that decouples producers from consumers. It does not compute analytics. Spark and Flink are the processing engines: they read the events, parse and filter them, keep state, apply windows and watermarks and produce results.

**2. How Spark represents a stream.** As an unbounded table to which new rows are continuously appended. The query is written like a normal DataFrame query; Spark runs it incrementally on each batch of new rows, updates its stored state (for example the count per window and department) and emits the changed results according to the output mode.

**3. Micro-batch.** A small batch of the newly arrived records that Spark processes at each trigger. Advantage: it reuses the efficient batch engine, gives high throughput and simple fault tolerance (offsets recorded per batch). Trade-off: latency is limited by the batch interval and batch execution time (typically hundreds of milliseconds to seconds), unlike record-at-a-time engines.

**4. `startingOffsets` and `subscribe`.** `subscribe` says which Kafka topic(s) to read. `startingOffsets` says where to start the first time a query runs (`earliest` = from the beginning, `latest` = only new messages). When restarting from an existing checkpoint, Spark ignores it and resumes from the offsets saved in the checkpoint.

**5. Why define the JSON schema.** Kafka values are plain bytes, with no schema. `from_json` needs the schema to turn text into typed columns, and a streaming query must know its columns and types before it starts. An explicit schema is faster than inferring it, keeps types stable and turns malformed records into nulls that can be filtered.

**6. Event time vs processing time (one event).** Event time is when the check-in happened (`eventTime` in the JSON); processing time is when Spark handles it. Example: event 7 (S512, Physics) has the earlier eventTime base+12 s but is the last one sent, so it arrives after events with eventTime base+48 s. Spark still counts it in the window of its `eventTime`, not the window of its arrival. [FILL IN: real values from your producer output and Spark output.]

**7. Watermark.** The watermark is the maximum event time seen so far minus the allowed lateness (here 30 s). Spark uses it to decide when a window is final and its state can be dropped. It does not guarantee that no late event is lost: events later than the watermark may be dropped, and the guarantee only goes one way (events within the threshold are aggregated; older ones may or may not be). The `--late-demo` producer option shows an event being ignored. [FILL IN: your observation.]

**8. Tumbling, sliding and session windows.** Tumbling: fixed-size, non-overlapping windows (each event in exactly one), e.g. check-ins per minute. Sliding: fixed-size windows that overlap because they advance by a smaller slide (each event in several), e.g. a 2-minute window every 30 s for smoother monitoring. Session: windows defined by activity, closed when no event arrives for a gap (e.g. 5 minutes), so their length varies per key (per student).

**9. What a checkpoint preserves.** The offsets read so far, the metadata and state of the query (for example the partial counts per window), and the commit log of completed batches. The location must stay the same because Spark identifies the query and finds its progress through that path: a new or deleted folder is a new query that starts from `startingOffsets` again and loses its state.

**10. Two differences between Spark Structured Streaming and Flink.** (Check the wording against Lecture 06.) First, the execution model: Spark Structured Streaming runs micro-batches, while Flink processes records one at a time as a native streaming engine, giving it lower latency. Second, state and time handling: Flink has richer built-in state, timers and event-time control for stream-first applications, while Spark offers a unified batch + streaming API and a large ecosystem (SQL, MLlib, batch jobs).

**11. Engine for the smart-campus scenario.** Spark Structured Streaming. Latency: attendance monitoring tolerates seconds, so micro-batches are enough. Event-time handling: windows and watermarks cover the per-minute counts. State: counts per window and department are small. Ecosystem: it integrates with Kafka, Python and later analytics or ML in the same stack. Team skills: Python/PySpark is already known from the course. Flink would be preferable if the campus needed sub-second alerts, complex event patterns or very large long-lived state.

**12. Screenshots.** Included in `screenshots/`: Kafka topic description, producer output, Spark output, recovery experiment plus one more experiment. Flink: query and analysis in `flink_window.sql` ([FILL IN: output if you ran it]).

## 4. Problems encountered and solutions

[FILL IN: e.g. connector package version mismatch, Kafka not reachable, checkpoint compatibility error when changing the window, and how you solved each.]
