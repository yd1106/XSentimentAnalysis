# XSentimentAnalysis

Real-time sentiment analysis over a tweet stream, built on **Kafka + Spark Structured Streaming**.

A Spark ML pipeline is trained offline on the Sentiment140 corpus, then applied to a live
Kafka stream: a producer replays tweets onto `raw-tweets`, a streaming job classifies each
one and writes it to `classified-tweets`, and a monitor plus a web dashboard show the
sentiment split moving in real time.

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

## Quick start

Needs a machine with Java, Spark, Kafka and Jupyter already installed (any recent
versions — `setup_vm.sh` detects what's there).

**1. Get the dataset** (228 MB, not in this repo — one-time, skip if `data/` already has it):

```bash
mkdir -p data && cd data
kaggle datasets download -d kazanova/sentiment140 && unzip sentiment140.zip
cd ..
```

Needs the [Kaggle CLI](https://www.kaggle.com/docs/api) configured (`pip install kaggle`
+ an API token), or download the CSV by hand from
[the dataset page](https://www.kaggle.com/datasets/kazanova/sentiment140) and place it at
`data/training.1600000.processed.noemoticon.csv`.

**2. Run everything:**

```bash
bash run_all.sh
```

This checks/repairs the environment, starts Kafka, runs all three notebooks (the model is
already trained — no need to redo that), and starts the dashboard. Takes about 10 minutes.
Open the printed URL (**http://127.0.0.1:7070**) in a browser to watch it live.

That's it. For a shorter demo: `bash run_all.sh 300` (5 minutes instead of 10).

## If something goes wrong

`bash run_all.sh` prints progress as it goes, and full logs land in `logs/`. For manual,
step-by-step instructions and a troubleshooting table, see **[RUNNING.md](RUNNING.md)**.

## Layout

| Path | What it is |
| --- | --- |
| `run_all.sh` | One-command demo run: Kafka + all three notebooks + dashboard |
| `notebooks/A_model_training.ipynb` | Trains and evaluates the sentiment pipeline (already run — `models/` has the output) |
| `notebooks/B_producer.ipynb` | Replays the tweet split onto the `raw-tweets` topic |
| `notebooks/B_monitor.ipynb` | Consumes `classified-tweets` and reports throughput / sentiment split |
| `notebooks/C_streaming_analytics.ipynb` | Structured Streaming job: classify, window, aggregate |
| `dashboard.py` | Stdlib-only web dashboard over `classified-tweets` (Server-Sent Events) |
| `models/` | Trained pipeline (`sentiment_pipeline_model`) and a small `stub_model` fixture |
| `setup_vm.sh` / `start_kafka.sh` / `run_notebook.sh` | Environment setup, Kafka control, headless notebook execution — see RUNNING.md |

## Conventions

- Broker `localhost:9092`; topics `raw-tweets` and `classified-tweets`.
- Text cleaning must stay byte-identical between training and inference — the same
  cleaning cell appears in `A_model_training` and `C_streaming_analytics`, and any drift
  degrades predictions silently.
- Paths are relative to the project root; `run_notebook.sh` exists because Spark freezes
  the JVM's working directory at kernel start.
