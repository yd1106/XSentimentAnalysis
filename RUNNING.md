# Running the project on Ubuntu

Assumes Java, Spark and Kafka are already installed. Everything below is run from the
**project root** (the directory holding `notebooks/`), never from inside `notebooks/`.

---

## 1. One-time setup

### 1.1 Get the dataset

The trained model is committed, so **you do not need to train anything**. But the producer
builds its replay file from the raw CSV, so you still need it:

```bash
mkdir -p data
```

Download [Sentiment140](https://www.kaggle.com/datasets/kazanova/sentiment140) and put the file at
`data/training.1600000.processed.noemoticon.csv` (~228 MB). With the Kaggle CLI configured:

```bash
cd data && kaggle datasets download -d kazanova/sentiment140 && unzip sentiment140.zip
```

### 1.2 Python packages

```bash
pip install confluent-kafka pandas matplotlib numpy "notebook<7"
```

**Pin `notebook<7`.** Step 7 of `setup_vm.sh` appends a Jupyter config that imports
`notebook.services.kernels.kernelmanager.MappingKernelManager` — an API that Notebook 7 removed.
With Notebook 7 installed, that config makes Jupyter fail to start. If that already happened,
delete the block between the `>>> bigdata-project` and `<<< bigdata-project` markers in
`~/.jupyter/jupyter_notebook_config.py`.

Do **not** `pip install pyspark` — it would shadow your real Spark install with a possibly
different version.

### 1.3 Run the environment check

```bash
bash setup_vm.sh --check
```

This changes nothing. It verifies Java, Spark, Jupyter, the Python packages, `$KAFKA_HOME` and the
Spark-Kafka connector, and reports what it *would* do. Read the output, then run it for real:

```bash
bash setup_vm.sh
```

It installs missing Python packages, repairs `$KAFKA_HOME` if it points somewhere broken,
pre-downloads the Spark-Kafka connector JAR into `~/.ivy2` (so later runs work offline), creates
`data/ models/ notebooks/ checkpoints/`, and adds the Jupyter kernel-cwd fix.

**Write down the launch command it prints at the end.** It contains the connector coordinate
derived from *your* Spark version, e.g. `org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0`. You
need it in step 3.

If it edited `~/.bashrc`, open a new terminal or `source ~/.bashrc` before continuing.

---

## 2. Start Kafka (every session)

```bash
bash start_kafka.sh
```

Starts ZooKeeper + broker and creates the topics `raw-tweets` and `classified-tweets`. Safe to
re-run. It should print both topics at the end.

Kafka state lives in `/tmp`, so **after a reboot the topics are gone and you must run this again**.

This script uses ZooKeeper mode, which Kafka 4.0 removed. If you are on Kafka 4.x it will fail —
you need a 3.x Kafka for these scripts.

---

## 3. Launch the notebooks

Use the `pyspark` launcher, not plain `jupyter notebook` — it puts the Kafka connector on the
Spark classpath and pre-creates `spark` and `sc`:

```bash
export PYSPARK_DRIVER_PYTHON=jupyter
export PYSPARK_DRIVER_PYTHON_OPTS=notebook
pyspark --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0
```

Replace the coordinate with the one `setup_vm.sh` printed for your Spark version.

---

## 4. Run order — this matters

Part C subscribes with `startingOffsets: latest`, so **it only sees messages produced after it
starts**. Start it first and let it reach the running state before the producer sends anything, or
the monitor stays empty and the run looks broken.

| Order | Notebook | Note |
| --- | --- | --- |
| — | `A_model_training.ipynb` | **Skip it.** The trained model is already in `models/sentiment_pipeline_model`. Only run this if you want to reproduce the training (long — it fits two models over 1.1M rows). |
| 1 | `C_streaming_analytics.ipynb` | Run top to bottom. Both queries must be running. **Leave it open.** |
| 2 | `B_producer.ipynb` | First run exports `data/stream_split_csv/` with Spark (one-off, a few minutes); afterwards it needs no Spark. Then it sends at 20 msg/s. |
| 3 | `B_monitor.ipynb` | Operator console — one line per classified tweet plus a live sentiment split. |

Before running C, set your subject words in its **Contract 6** config cell:

```python
TRACKED_KEYWORDS = ["work", "love", "today", "school"]
```

Keywords must be lowercase `a-z` only — the text cleaner strips everything else, so a keyword with
digits or punctuation can never match. C warns you if you use one.

---

## 5. The live dashboard (optional)

In a separate terminal, from the project root:

```bash
python dashboard.py
```

Open the URL it prints. It is read-only — a fresh random consumer group that never commits
offsets — so it cannot disturb the monitor or C's queries.

To see the UI with no Kafka and no notebooks running at all:

```bash
python dashboard.py --demo
```

---

## 6. Starting a clean run

Re-running C does **not** re-read from `latest`: the checkpoint resumes from committed offsets
instead. This is the single most common reason a second run behaves oddly. For a clean slate:

```bash
bash start_kafka.sh --reset
rm -rf checkpoints/classified_sink
```

Then start again from step 4. To shut everything down:

```bash
bash start_kafka.sh --stop
```

---

## 7. Headless execution

To execute a notebook without the browser:

```bash
bash run_notebook.sh --kafka notebooks/C_streaming_analytics.ipynb
```

The executed copy lands in `runs/<name>-<timestamp>.ipynb`; the source notebook is untouched.

Note `--kafka` is hardcoded to `spark-sql-kafka-0-10_2.12:3.3.0`. If your Spark is a different
version, pass the right one yourself:

```bash
bash run_notebook.sh --packages org.apache.spark:spark-sql-kafka-0-10_2.12:YOUR_SPARK_VERSION notebooks/C_streaming_analytics.ipynb
```

Notebooks with infinite loops (the producer loop, C's display loop) run until the cell timeout —
bound them first or use `--timeout`.

---

## 8. Troubleshooting

| Symptom | Cause |
| --- | --- |
| Notebook raises "`data/` is not visible" | Jupyter was launched from `notebooks/`. Relaunch from the project root. |
| Monitor shows nothing, no errors | The producer started before C was streaming. `startingOffsets: latest` — see §4. |
| Second run behaves differently from the first | Stale checkpoint. See §6. |
| Jupyter won't start after `setup_vm.sh` | Notebook 7 vs the kernel-cwd config. See §1.2. |
| `no such topic` | Kafka state is in `/tmp` and was wiped by a reboot. Re-run `start_kafka.sh`. |
| Connector download fails | `--packages` needs internet on first use. `setup_vm.sh` pre-caches it into `~/.ivy2`. |
| Model paths resolve under `notebooks/` | Same cwd problem as row 1 — `notebooks/models/` in this repo is a fossil of exactly that mistake. |

To test Part C without the real model, flip one line in its Contract 6 cell:

```python
MODEL_PATH = "models/stub_model"
```

That is the only documented integration switch — nothing else in that cell may change.
