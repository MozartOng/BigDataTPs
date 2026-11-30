# TP07 – Hadoop MapReduce: Technical Report

**Module:** Big Data Analytics, Master 2 IA & Data Science, University of Eloued (2026/2027)
**Environment:** Ubuntu on WSL2 (Windows 10), Hadoop 3.3.6 in pseudo-distributed mode (HDFS + YARN, 1 node), Java 11, Python 3, Hadoop Streaming.

## 1. Work completed

| Task | Job | Result |
|---|---|---|
| WordCount | `wordcount-output` | 21 distinct words, e.g. data = 4, hadoop = 2, mapreduce = 2, in = 2 |
| Objective A | `department-counts` | Computer Science = 3, Mathematics = 3, Physics = 3 (check-in records, not unique students) |
| Objective B | `event-type-counts` | check-in = 9, open-course = 2, library-entry = 1 |
| Objective C | `late-checkins` | 4 check-ins strictly after 08:15 UTC (S204 at 08:20, 08:30, 08:40; S411 at 08:22) |
| Experiment A | `department-counts-r1`, `-r2` | 1 vs 2 reducers, identical totals |
| Experiment B | `department-counts-comb` | combiner reduced reduce input from 9 to 6 records |
| Experiment C | `late-checkins-maponly` | map-only job, same 4 rows |
| Experiment D | `department-counts-large` | 20,000 synthetic rows, 14,048 check-ins |

Note: the lab sheet lists Mathematics = 2 for Objective A. The data contains three Mathematics check-ins (events 2, 6, 12), and the total must equal the 9 check-ins of Objective B, so 3 is correct. Likewise `in` occurs twice in `wordcount.txt`, and the mapper lowercases words, so the output shows `hdfs` rather than `HDFS`.

## 2. Results table

| Run | Input size | Mappers | Reducers | Combiner | Map output records | Reduce input records | Runtime | Observations |
|---|---|---|---|---|---|---|---|---|
| A1 | small CSV (12 rows) | 2 | 1 | no | 9 | 9 | _fill from log_ | 1 part file (43 bytes) |
| A2 | small CSV (12 rows) | 2 | 2 | no | 9 | 9 | _fill from log_ | 2 part files (29 + 14 bytes), same totals |
| B | small CSV (12 rows) | 2 | 1 | yes | 9 | 6 | _fill from log_ | combine input 9 → output 6 |
| C | small CSV (12 rows) | 2 | 0 | no | 4 | n/a | _fill from log_ | no shuffle/sort, output in file order |
| D | 20,000 rows | 2 | 1 | no | 14,048 | 14,048 | _fill from log_ | output totals sum to 14,048 |

Experiment D output: Biology 2786, Chemistry 2789, Computer Science 2821, Mathematics 2845, Physics 2807 (sum = 14,048).

Runtimes were not in the saved counters. Compute each as completion time minus job start time from `output/exp*.log`, or read them from the ResourceManager UI.

## 3. Answers to the report questions

**1. HDFS, YARN and MapReduce.**
HDFS stores the data: files are split into blocks held by DataNodes, and the NameNode keeps the metadata. YARN schedules resources: the ResourceManager and NodeManagers allocate containers for tasks. MapReduce executes the computation (map, shuffle/sort, reduce) inside those containers.

**2. Data flow from HDFS input to output.**
The input file in HDFS is divided into input splits. A RecordReader turns each split into records, and one map task runs per split. Each mapper emits intermediate key-value pairs. The partitioner assigns each key to a reducer, and the shuffle transfers the data to the reducers, where it is sorted and grouped by key. Each reducer aggregates the values of each key and writes `part-*` files to the HDFS output directory, along with an empty `_SUCCESS` marker.

**3. Key/value types and WordCount's intermediate pairs.**
With the default text input format, the framework reads (byte offset, line of text) pairs. Hadoop Streaming passes only the line to the script on stdin, so the Python mapper sees one text line at a time. WordCount emits `(word, 1)`, written as `word<TAB>1`. Reducers receive sorted `key<TAB>value` lines and parse them with `split("\t")`.

**4. Shuffle and Sort; why one key goes to one reducer.**
Shuffle moves map output across the network to the reducers, and sort orders and groups it by key. All values of a key must reach the same reducer because a reducer can only aggregate what it receives. Otherwise each reducer would produce only a partial result for that key.

**5. The partitioner.**
The partitioner decides which reducer receives each key, by default `hash(key) mod number_of_reducers`. If a custom partitioner sent one key to several reducers, each reducer would output a partial aggregate for that key. The same key would then appear in several part files with wrong totals. In Experiment A2, each department appeared in only one of the two part files, which is the intended behavior.

**6. Why a combiner reduces traffic; when it is safe.**
A combiner aggregates map output locally before the shuffle, so fewer records cross the network. In Experiment B, reduce input dropped from 9 to 6 records (combine input 9, output 6). The reduction is limited because each of the 2 mappers combines only its own output. A combiner is safe when the operation is associative and commutative (sum, count, max, min) and the combiner's output type matches the reducer's input type. Averages must not be combined by averaging local averages. Sum and count should be carried instead. Hadoop may run the combiner zero, one or several times, so the result must be correct without it.

**7. One reducer vs two reducers vs map-only.**
- One reducer: one part file (43 bytes) with all 3 departments.
- Two reducers: two part files (29 and 14 bytes). Computer Science and Physics went to `part-00000`, Mathematics to `part-00001`. The totals are identical, and each key appears in one file only. Reduce input was 9 records in both runs, so the work did not decrease. With 12 rows, task startup and shuffle overhead dominate, so two reducers should not be expected to be faster.
- Map-only (`mapreduce.job.reduces=0`): no reduce tasks, no shuffle or sort. Mapper output goes directly to HDFS. The 4 late check-ins appeared in input order (S204 08:20, S411 08:22, S204 08:30, S204 08:40) instead of grouped by key. This suits record-level filtering where no grouping is needed.

**8. Why Hadoop rejects an existing output directory.**
It prevents accidental overwriting or mixing of previous results. It also keeps task retries and output commits safe: each job writes to a clean, unambiguous location. The output must be deleted (`hdfs dfs -rm -r`) or a new path used before rerunning.

**9. Input splits and mapper tasks.**
One map task is created per input split. A large file spans several blocks and gives several splits, and many small files give at least one split each, so one mapper per file is not guaranteed. In our runs every job reported `number of splits: 2`, even though both CSV files are far smaller than the 128 MB HDFS block size. This suggests that Hadoop Streaming (old MapReduce API) divides the input into 2 splits by default, based on the default map-count hint. This explanation has not been verified by rerunning with `-D mapreduce.job.maps=1`.

**10. TP06 (Spark Structured Streaming) vs TP07 (Hadoop MapReduce).**

| Aspect | Spark Structured Streaming (TP06) | Hadoop MapReduce (TP07) |
|---|---|---|
| Processing model | Continuous micro-batches over unbounded data | Batch jobs over a fixed set of files |
| Input source | Kafka topic | Files in HDFS |
| Latency | Seconds or less | Minutes or more (job startup, disk I/O) |
| State | Kept in memory, with checkpointing for recovery | No cross-job state; tasks re-execute after failure, intermediate data goes to disk |
| Typical use | Live alerts and dashboards | Large offline analysis, nightly batch reports |

**11. Which solution to choose.**
(a) For continuous campus alerts, I would choose Spark Structured Streaming. It processes events as they arrive with low latency and fault-tolerant state, while MapReduce can only process data that has already been collected. (b) For nightly analysis of a very large historical dataset, I would choose a batch approach on HDFS. MapReduce is robust and scales to very large data, though a Spark batch job would normally be faster because it keeps intermediate data in memory. Latency does not matter for a nightly job, so throughput and reliability decide.

## 4. Conclusions

The same logic ran locally with `cat | mapper | sort | reducer` and on Hadoop with identical results. The experiments showed the partitioner sending each key to one reducer, a combiner reducing shuffle volume (9 to 6 records), and a map-only job skipping the shuffle. Because the inputs are tiny and the cluster has one node, runtime differences between runs mostly reflect task startup overhead, so no performance improvement is claimed.
