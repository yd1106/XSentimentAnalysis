# XSentimentAnalysis

Real-time sentiment analysis over a tweet stream, built on **Kafka + Spark Structured Streaming**.

A Spark ML pipeline is trained offline on the Sentiment140 corpus, then applied to a live
Kafka stream: a producer replays tweets onto `raw-tweets`, a streaming job classifies each
one and writes it to `classified-tweets`, and a monitor plus a web dashboard show the
sentiment split moving in real time.

## Pipeline

```
Sentiment140 CSV
  ├─ id%10<=6 ─> A_model_training ─> models/sentiment_pipeline_model
  │                                            │
  └─ id%10>=7 ─> B_producer ─> [raw-tweets] ─> C_streaming_analytics
                                                      │
                                              [classified-tweets]
                                                      ├─> B_monitor (notebook)
                                                      └─> dashboard.py (browser, SSE)
```

The model is a five-stage Spark ML `Pipeline`: `Tokenizer` → `StopWordsRemover` →
`HashingTF` → `IDF` → `LinearSVC`.

## Layout

| Path | What it is |
| --- | --- |
| `notebooks/A_model_training.ipynb` | Trains and evaluates the sentiment pipeline, saves it to `models/` |
| `notebooks/B_producer.ipynb` | Replays the tweet split onto the `raw-tweets` topic |
| `notebooks/B_monitor.ipynb` | Consumes `classified-tweets` and reports throughput / sentiment split |
| `notebooks/C_streaming_analytics.ipynb` | Structured Streaming job: classify, window, aggregate |
| `dashboard.py` | Stdlib-only web dashboard over `classified-tweets` (Server-Sent Events) |
| `setup_vm.sh` | Prepares the VM: verifies Java/Spark/Python, repairs `$KAFKA_HOME`, pre-fetches connector JARs |
| `start_kafka.sh` | Brings up ZooKeeper + broker and creates the two topics (idempotent) |
| `run_notebook.sh` | Executes a notebook headlessly with the kernel pinned to the project root |
| `models/` | Trained pipeline (`sentiment_pipeline_model`) and a small `stub_model` fixture |

## Getting the data

The training corpus is **not** in this repo (228 MB). Download
[Sentiment140](https://www.kaggle.com/datasets/kazanova/sentiment140) and place it at:

```
data/training.1600000.processed.noemoticon.csv
```

`notebooks/B_producer.ipynb` exports the STREAM split to `data/stream_split_csv/` on its first
run and then replays it; after that export exists, the producer needs no Spark at all.

## Running it

> Step-by-step setup and run instructions for a machine that already has Java, Spark and
> Kafka installed: **[RUNNING.md](RUNNING.md)**.

```bash
bash setup_vm.sh --check
```

```bash
bash start_kafka.sh
```

Then run the notebooks in order — `A_model_training`, `C_streaming_analytics` (leave it
streaming), `B_producer`, and `B_monitor` — or execute one headlessly:

```bash
bash run_notebook.sh --kafka notebooks/C_streaming_analytics.ipynb
```

For the live browser view:

```bash
python dashboard.py
```

`python dashboard.py --demo` runs it against a synthetic feed with no Kafka required.

## Conventions

- Broker `localhost:9092`; topics `raw-tweets` and `classified-tweets`.
- Text cleaning must stay byte-identical between training and inference — the same
  cleaning cell appears in `A_model_training` and `C_streaming_analytics`, and any drift
  degrades predictions silently.
- Paths are relative to the project root; `run_notebook.sh` exists because Spark freezes
  the JVM's working directory at kernel start.
