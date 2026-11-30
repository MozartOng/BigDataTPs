# TP07 – Hadoop MapReduce (Hadoop Streaming, Python)

## Environment
- Windows 10 with WSL2 (Ubuntu), Hadoop 3.3.6 pseudo-distributed (HDFS + YARN), Java 11, Python 3
- Streaming JAR: `export STREAMING_JAR=$(find "$HADOOP_HOME" -name 'hadoop-streaming*.jar' | head -1)`

## Structure
- `data/` input files (`wordcount.txt`, `campus_events.csv`; `generate_events.py` is in `src/`)
- `src/` mappers, reducers, data generator
- `screenshots/` evidence, `report.md` results and answers

## Run (from this folder)
```bash
hdfs dfs -mkdir -p /user/$USER/tp07/input
hdfs dfs -put -f data/*.txt data/campus_events.csv /user/$USER/tp07/input/
chmod +x src/*.py
# test locally first
cat data/campus_events.csv | python3 src/campus_mapper.py | sort | python3 src/campus_reducer.py
# run on Hadoop (use a fresh output path each time)
hadoop jar "$STREAMING_JAR" -files src/campus_mapper.py,src/campus_reducer.py \
  -mapper "python3 campus_mapper.py" -reducer "python3 campus_reducer.py" \
  -input /user/$USER/tp07/input/campus_events.csv -output /user/$USER/tp07/department-counts
```
Other jobs: WordCount (`wc_*`), event types (`eventtype_mapper.py`), late check-ins (`late_mapper.py` + `identity_reducer.py`).
Experiments: `-D mapreduce.job.reduces=2`, `-combiner`, `-D mapreduce.job.reduces=0`, large input.
