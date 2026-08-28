# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A university course project (Big Data Analytics 10351) split across three notional authors —
**Student A** (model training), **Student B** (stream ingestion + monitoring), **Student C**
(streaming analytics). Sentiment140 tweets are replayed through Kafka and classified by a Spark
ML pipeline in a Structured Streaming job.

The work is deliberately structured around six frozen **Contracts** — see below. They are the
single most important thing to understand before changing anything: most of the code's apparent
redundancy (duplicated config cells, a duplicated cleaning function) is a contract requirement,
not an accident to be refactored away.

## The Contracts

`PROJECT_PLAN.md` is the contracts' source of truth and is **not in this repo** — it lived on the
course VM. `SETUP.md` is likewise a dangling symlink to `/home/linuxu/BigData_FinalProject/`.
The contracts are therefore reconstructable only from the notebooks, which quote them verbatim.
Treat the quoted cells as authoritative and do not "clean up" the duplication.

| # | What it freezes | Where it appears |
| --- | --- | --- |
| 1 | Data split: `id % 10 <= 6` = TRAIN (Part A only), `id % 10 >= 7` = STREAM (Part B only); within TRAIN, `randomSplit([0.8, 0.2], seed=42)` | A cell ~10/16, B_producer |
| 2 | `clean_text(df, text_col)` — lowercase, strip URLs/mentions/`#`, drop non-`a-z`, collapse whitespace | **byte-identical** in A and C |
| 3 | The 5 pipeline stages and every hyperparameter: `Tokenizer` → `StopWordsRemover` → `HashingTF(numFeatures=65536)` → `IDF` → classifier; `LogisticRegression(maxIter=100, regParam=0.001)`, `LinearSVC(maxIter=50, regParam=0.01)` | A cell ~28 |
| 4 | `raw-tweets` message: UTF-8 JSON, keys exactly `id`, `ts`, `user`, `text`; `ts` is **send** time in epoch millis, not the tweet's date | B_producer |
| 5 | `classified-tweets` message: keys exactly `id`, `ts`, `text`, `keyword`, `prediction` (`1.0` positive / `0.0` negative); the `__all__` bucket is **not** forwarded to Kafka | C cell ~29 |
| 6 | Runtime config cell — broker, topic names, `TRACKED_KEYWORDS`, `RATE_PER_SEC = 20`, `WINDOW = "60 seconds"`, `MODEL_PATH` | reproduced verbatim in every notebook |

Contract 2 is the sharpest trap: A applies `clean_text` before `pipeline.fit()`, C applies it
before `model.transform()`. If the two copies drift by a single character the model sees an
unfamiliar token distribution and accuracy degrades **silently, with no error anywhere**. Any
edit to one copy must be mirrored into the other.

Cells marked `DEVIATION #n` are deliberate, documented departures from the plan — preserve the
markers when editing near them. Same for the `golden rule n` annotations on the streaming queries.

## Dataflow

```
data/training.1600000.processed.noemoticon.csv   (Sentiment140, 1.6M rows, NOT in repo)
   │
   ├─ id%10<=6 ─> A_model_training ─> models/sentiment_pipeline_model   (LinearSVC won)
   │
   └─ id%10>=7 ─> B_producer ─> data/stream_split_csv/ ─> [raw-tweets] @ 20 msg/s
                                                              │
                                        C_streaming_analytics ─┤ clean → classify → tag
                                                              │
                              ├──> [classified-tweets] ──> B_monitor  /  dashboard.py
                              └──> in-memory table `sentiment_agg` (60s tumbling windows)
```

`label = target / 4.0`, mapping Sentiment140's `0`/`4` onto `0.0`/`1.0`.

**Keyword bucketing (C).** After classification the stream is fanned out with `unionByName`:
one `__all__` bucket carrying every tweet, plus one bucket per tracked keyword holding whole-word
`rlike` matches against `text_clean`. A tweet matching two keywords is therefore emitted multiple
times — by design. `__all__` feeds the windowed aggregation only; Contract 5 forbids forwarding it
to Kafka.

**The two streaming queries in C are independent sinks on one logical stream.** The Kafka sink is
`append` mode with `checkpointLocation`; the aggregation uses a `memory` sink in `complete` mode
with **no** checkpoint (DEVIATION #5), so every poll of `sentiment_agg` returns a full snapshot
rather than a delta.

## Working with the notebooks

**Everything resolves relative to the project root**, never `notebooks/`. Jupyter must be launched
from the root. Notebooks fail fast with an explicit error if `data/` is not visible from the cwd.

For headless execution always use the wrapper — plain `jupyter nbconvert --execute` starts the
kernel in the notebook's directory, the Spark JVM freezes that as `user.dir`, and every relative
path silently resolves under `notebooks/`:

```bash
bash run_notebook.sh --kafka notebooks/C_streaming_analytics.ipynb
```

`--kafka` adds `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0`; `--timeout N` sets
the per-cell timeout (default 3600s). The executed copy lands in `runs/<name>-<stamp>.ipynb` and
the source notebook is never modified.

The stray `notebooks/models/stub_model` directory is the fossil of a run made with the wrong
working directory — a useful tell that this mistake has already happened once.

Notebooks assume a PySpark-launched kernel where `spark` and `sc` already exist; they only build a
`SparkSession` if the name is genuinely undefined, and must never create a second SparkContext.

B_producer needs Spark for its export step only. Once `data/stream_split_csv/` exists it runs
end-to-end with no Spark at all.

## Commands

```bash
bash setup_vm.sh --check
```

Reports on Java/Spark/Python/Jupyter, `$KAFKA_HOME`, and the Ivy-cached connector JARs without
changing anything; drop `--check` to let it repair. It derives the Spark-Kafka connector
coordinate from the *detected* Spark and Scala versions rather than hardcoding them, and works
around a VM image whose `KAFKA_HOME` symlink points at a Kafka that was never installed.

```bash
bash start_kafka.sh
```

Starts ZooKeeper + broker and creates `raw-tweets` / `classified-tweets`. Idempotent.
`--reset` purges the topics, `--stop` shuts everything down. Kafka runs in ZooKeeper mode with
state in `/tmp`, so a reboot wipes the topics and this must be re-run.

```bash
python dashboard.py --demo
```

Stdlib-only HTTP + Server-Sent Events dashboard (no Flask). `--demo` needs no Kafka at all, which
makes it the fastest way to exercise the UI. Live mode consumes with a fresh random group id and
never commits offsets, so it cannot disturb B_monitor or C's queries. `--from-beginning` replays
the topic; `--port` moves it off the default.

## Testing

There is no test framework, no `requirements.txt`, and no CI. Verification is the **acceptance
criteria checklists** at the end of each notebook (`spec §4`), which assert against live Kafka and
real data — e.g. the producer round-trips a smoke message and asserts the Contract-4 key set on a
real serialized payload, and asserts zero rows violate `id % 10 >= 7`. When changing behaviour,
update and re-run the relevant checklist rather than adding a parallel test suite.

`models/stub_model` is a tiny LogisticRegression fixture for testing Part C standalone. Switching
`MODEL_PATH` between it and `models/sentiment_pipeline_model` is the single documented integration
switch — the surrounding Contract 6 block is otherwise verbatim.

## Repo hygiene

`data/`, `backups/`, `checkpoints/`, `runs/` and `.ipynb_checkpoints/` are gitignored — the
ignore patterns are root-anchored (`/data/`) on purpose, because a bare `data/` also matches the
`data/` directories inside saved Spark ML models and would silently strip the model coefficients.
Notebooks are committed **with their outputs**, which is intentional here: the executed output is
the evidence the acceptance criteria passed.

The GitHub remote is public.
