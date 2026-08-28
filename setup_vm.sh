#!/usr/bin/env bash
# =============================================================================
# setup_vm.sh — prepare THIS VM to run the Kafka + Spark sentiment project.
#
# The VM image already ships Spark, Kafka, Java and an Anaconda Python that has
# confluent-kafka / pandas / matplotlib. This script therefore does NOT reinstall
# anything that is already present. It:
#
#   1. verifies Java / Spark / Python / Jupyter,
#   2. repairs $KAFKA_HOME (the image ships a symlink pointing at a Kafka that
#      was never installed),
#   3. installs ONLY the Python packages that are genuinely missing,
#   4. pre-downloads the Spark-Kafka connector JARs matching THIS Spark build
#      into ~/.ivy2 so the demo also works with no internet,
#   5. creates the project directory tree and checks for the dataset.
#
# Safe to re-run: every step checks before it acts.
#
# Usage:  bash setup_vm.sh          # normal run
#         bash setup_vm.sh --check  # report only, change nothing
# =============================================================================

set -uo pipefail

CHECK_ONLY=0
[ "${1:-}" = "--check" ] && CHECK_ONLY=1

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASHRC="$HOME/.bashrc"
MARKER="# >>> bigdata-project setup_vm.sh >>>"

RED=$'\033[31m'; GRN=$'\033[32m'; YLW=$'\033[33m'; BLD=$'\033[1m'; RST=$'\033[0m'
ok()   { printf "  ${GRN}OK${RST}   %s\n" "$*"; }
warn() { printf "  ${YLW}WARN${RST} %s\n" "$*"; }
fail() { printf "  ${RED}FAIL${RST} %s\n" "$*"; FAILED=1; }
act()  { printf "  ${BLD}->${RST}   %s\n" "$*"; }
hdr()  { printf "\n${BLD}%s${RST}\n" "$*"; }

FAILED=0
NEEDS_RESOURCE=0
NEEDS_RESTART=0

# -----------------------------------------------------------------------------
hdr "1. Java"
# -----------------------------------------------------------------------------
if command -v java >/dev/null 2>&1; then
    JAVA_V=$(java -version 2>&1 | head -1)
    JAVA_MAJOR=$(java -version 2>&1 | head -1 | sed -E 's/.*"(1\.)?([0-9]+).*/\2/')
    if [ "$JAVA_MAJOR" = "8" ] || [ "$JAVA_MAJOR" = "11" ]; then
        ok "$JAVA_V"
    else
        warn "$JAVA_V — Spark 3.3 is tested on Java 8/11; 17+ may need --add-opens flags."
    fi
else
    fail "java not found on PATH."
fi

# -----------------------------------------------------------------------------
hdr "2. Spark"
# -----------------------------------------------------------------------------
: "${SPARK_HOME:=/usr/local/spark/spark}"
if [ ! -x "$SPARK_HOME/bin/spark-submit" ]; then
    # last resort: follow whatever pyspark is on PATH
    if command -v pyspark >/dev/null 2>&1; then
        SPARK_HOME="$(cd "$(dirname "$(readlink -f "$(command -v pyspark)")")/.." && pwd)"
    fi
fi

if [ -x "$SPARK_HOME/bin/spark-submit" ]; then
    # Ask Spark itself; never trust a hard-coded version.
    SPARK_BANNER="$(env -u PYSPARK_DRIVER_PYTHON -u PYSPARK_DRIVER_PYTHON_OPTS \
                    "$SPARK_HOME/bin/spark-submit" --version 2>&1)"
    SPARK_VERSION=$(printf '%s' "$SPARK_BANNER" | grep -oE 'version [0-9]+\.[0-9]+\.[0-9]+' | head -1 | awk '{print $2}')
    SCALA_BIN=$(printf '%s' "$SPARK_BANNER" | grep -oE 'Scala version [0-9]+\.[0-9]+' | head -1 | awk '{print $3}')
    : "${SCALA_BIN:=2.12}"
    ok "Spark $SPARK_VERSION (Scala $SCALA_BIN) at $SPARK_HOME"
else
    fail "Spark not found. Set SPARK_HOME and re-run."
    SPARK_VERSION=""; SCALA_BIN="2.12"
fi

KAFKA_PACKAGE="org.apache.spark:spark-sql-kafka-0-10_${SCALA_BIN}:${SPARK_VERSION}"

# -----------------------------------------------------------------------------
hdr "3. Python + Jupyter"
# -----------------------------------------------------------------------------
# The notebooks run inside the kernel that `pyspark` launches, and that kernel is
# $PYSPARK_PYTHON — NOT /usr/bin/python3. Every dependency check below therefore
# targets that interpreter specifically.
PY="${PYSPARK_PYTHON:-}"
if [ -z "$PY" ] || [ ! -x "$PY" ]; then
    PY="$(command -v python || command -v python3)"
    warn "PYSPARK_PYTHON not set; falling back to $PY"
fi
ok "notebook interpreter: $PY ($($PY --version 2>&1))"

if command -v jupyter >/dev/null 2>&1; then
    ok "jupyter: $(command -v jupyter)"
else
    fail "jupyter not found on PATH."
fi

# -----------------------------------------------------------------------------
hdr "4. Python packages"
# -----------------------------------------------------------------------------
# module_name:pip_name  — pyspark is deliberately absent: it is supplied by
# $SPARK_HOME/python via the `pyspark` launcher, and pip-installing a second
# copy would shadow it with a possibly different version.
DEPS="confluent_kafka:confluent-kafka pandas:pandas matplotlib:matplotlib numpy:numpy notebook:notebook"
MISSING=""
for d in $DEPS; do
    mod="${d%%:*}"; pkg="${d##*:}"
    if ver=$("$PY" -c "import $mod,sys;print(getattr($mod,'__version__','present'))" 2>/dev/null); then
        ok "$mod $ver"
    else
        warn "$mod is MISSING"
        MISSING="$MISSING $pkg"
    fi
done

if [ -n "$MISSING" ]; then
    if [ "$CHECK_ONLY" = "1" ]; then
        act "(--check) would install:$MISSING"
    else
        act "installing:$MISSING"
        "$PY" -m pip install --quiet $MISSING \
            && ok "pip install finished" \
            || fail "pip install failed — check network / proxy."
    fi
else
    ok "all required Python packages already present — nothing to install."
fi

# `pyspark` must be importable *from the launcher*, not from pip.
if [ -f "$SPARK_HOME/python/lib/pyspark.zip" ]; then
    ok "pyspark supplied by \$SPARK_HOME/python (import works only under the \`pyspark\` launcher)"
else
    warn "\$SPARK_HOME/python/lib/pyspark.zip not found — 'import pyspark' may fail."
fi

# -----------------------------------------------------------------------------
hdr "5. Kafka"
# -----------------------------------------------------------------------------
# The image exports KAFKA_HOME=/usr/local/kafka/kafka, which is a symlink to
# kafka_2.13-2.2.1 — a directory that does not exist. The real install sits
# beside it. Repairing the symlink needs root, so we override KAFKA_HOME instead.
KAFKA_OK=0
if [ -n "${KAFKA_HOME:-}" ] && [ -x "${KAFKA_HOME}/bin/kafka-topics.sh" ]; then
    ok "KAFKA_HOME=$KAFKA_HOME (valid)"
    KAFKA_OK=1
else
    warn "KAFKA_HOME='${KAFKA_HOME:-unset}' does not contain bin/kafka-topics.sh"
    # newest real install under the usual roots
    REAL_KAFKA="$(ls -d /usr/local/kafka/kafka_* /opt/kafka_* "$HOME"/kafka_* 2>/dev/null \
                  | while read -r d; do [ -x "$d/bin/kafka-topics.sh" ] && echo "$d"; done \
                  | sort -V | tail -1)"
    if [ -n "$REAL_KAFKA" ]; then
        act "found a working Kafka at $REAL_KAFKA"
        if [ "$CHECK_ONLY" = "1" ]; then
            act "(--check) would append a KAFKA_HOME override to $BASHRC"
        elif grep -qF "$MARKER" "$BASHRC" 2>/dev/null; then
            ok "override block already present in $BASHRC"
        else
            {
                echo ""
                echo "$MARKER"
                echo "# The image's /usr/local/kafka/kafka symlink points at a Kafka that was"
                echo "# never installed. Point KAFKA_HOME at the real one and fix PATH."
                echo "export KAFKA_HOME=$REAL_KAFKA"
                echo 'export PATH="$KAFKA_HOME/bin:$PATH"'
                echo "# <<< bigdata-project setup_vm.sh <<<"
            } >> "$BASHRC"
            act "appended KAFKA_HOME override to $BASHRC"
        fi
        export KAFKA_HOME="$REAL_KAFKA"
        export PATH="$KAFKA_HOME/bin:$PATH"
        KAFKA_OK=1
    else
        fail "No Kafka install with bin/kafka-topics.sh found under /usr/local/kafka, /opt or \$HOME."
    fi
fi

if [ "$KAFKA_OK" = "1" ]; then
    KV=$(ls "$KAFKA_HOME"/libs 2>/dev/null | grep -oE '^kafka_[0-9.]+-[0-9.]+\.jar' | head -1)
    [ -n "$KV" ] && ok "Kafka distribution: ${KV%.jar}"
fi

# -----------------------------------------------------------------------------
hdr "6. Spark-Kafka connector JARs"
# -----------------------------------------------------------------------------
# Part C needs these on the Spark classpath. `--packages` fetches them on first
# use, which requires internet. Pre-fetching here means the demo runs offline.
CONNECTOR_JAR="$HOME/.ivy2/jars/org.apache.spark_spark-sql-kafka-0-10_${SCALA_BIN}-${SPARK_VERSION}.jar"
if [ -z "$SPARK_VERSION" ]; then
    fail "Skipping connector fetch — Spark version unknown."
elif [ -f "$CONNECTOR_JAR" ]; then
    ok "already cached: $KAFKA_PACKAGE"
elif [ "$CHECK_ONLY" = "1" ]; then
    act "(--check) would download $KAFKA_PACKAGE into ~/.ivy2"
else
    act "downloading $KAFKA_PACKAGE (first run only, needs internet)..."
    PROBE="$(mktemp -t sparkkafka-probe-XXXXXX.py)"
    cat > "$PROBE" <<'PYEOF'
from pyspark.sql import SparkSession
s = SparkSession.builder.appName("connector-prefetch").getOrCreate()
# Building the reader is enough to force KafkaSourceProvider to load.
# It does NOT require a running broker.
s.readStream.format("kafka") \
 .option("kafka.bootstrap.servers", "localhost:9092") \
 .option("subscribe", "raw-tweets").load()
print("CONNECTOR_VERIFIED")
s.stop()
PYEOF
    # PYSPARK_DRIVER_PYTHON=jupyter is exported globally by the image and would
    # make spark-submit try to run the script *as a jupyter subcommand*.
    if env -u PYSPARK_DRIVER_PYTHON -u PYSPARK_DRIVER_PYTHON_OPTS \
        "$SPARK_HOME/bin/spark-submit" --master "local[1]" \
        --packages "$KAFKA_PACKAGE" "$PROBE" 2>&1 | grep -q CONNECTOR_VERIFIED
    then
        ok "connector downloaded and verified on the classpath"
    else
        fail "connector could not be resolved — check internet access, then re-run."
    fi
    rm -f "$PROBE"
fi

# -----------------------------------------------------------------------------
hdr "7. Jupyter kernel working directory"
# -----------------------------------------------------------------------------
# Jupyter starts each kernel in the NOTEBOOK's directory. The Spark JVM inherits
# that directory and freezes it as `user.dir`, and Spark resolves relative paths
# ("data/...", "models/...") against the JVM's directory -- NOT against Python's.
# A notebook in notebooks/ would therefore read notebooks/data/... forever, and an
# os.chdir() cannot repair it because it moves Python only. Fix it at the source:
# make kernels start at the server's root directory when that root is this project.
JCFG="$HOME/.jupyter/jupyter_notebook_config.py"
JMARK="# >>> bigdata-project: keep kernels at the project root >>>"
if [ -f "$JCFG" ] && grep -qF "$JMARK" "$JCFG" 2>/dev/null; then
    ok "kernel-cwd override already present in $JCFG"
elif [ "$CHECK_ONLY" = "1" ]; then
    act "(--check) would add a kernel-cwd override to $JCFG"
else
    mkdir -p "$(dirname "$JCFG")"
    cat >> "$JCFG" <<'JEOF'

# >>> bigdata-project: keep kernels at the project root >>>
#
# Jupyter normally starts each kernel in the NOTEBOOK's own directory. That breaks
# Spark: the JVM inherits the kernel's working directory and freezes it as
# `user.dir`, and Spark resolves every relative path ("data/...", "models/...")
# against the JVM's directory -- not against Python's. A later os.chdir() moves
# Python only, so a notebook in notebooks/ would read notebooks/data/... forever.
#
# Below: when the server's root directory looks like this project (it contains both
# data/ and notebooks/), start kernels there. Everywhere else Jupyter behaves
# exactly as it always did.
import os
from notebook.services.kernels.kernelmanager import MappingKernelManager

_orig_cwd_for_path = MappingKernelManager.cwd_for_path


def _project_root_cwd_for_path(self, path, **kwargs):
    root = self.root_dir
    if (os.path.isdir(os.path.join(root, "data"))
            and os.path.isdir(os.path.join(root, "notebooks"))):
        return root
    return _orig_cwd_for_path(self, path, **kwargs)


MappingKernelManager.cwd_for_path = _project_root_cwd_for_path
# <<< bigdata-project: keep kernels at the project root <<<
JEOF
    act "added kernel-cwd override to $JCFG"
    NEEDS_RESTART=1
fi

# -----------------------------------------------------------------------------
hdr "8. Project tree"
# -----------------------------------------------------------------------------
for d in data models notebooks checkpoints; do
    if [ -d "$PROJECT_ROOT/$d" ]; then
        ok "$d/"
    elif [ "$CHECK_ONLY" = "1" ]; then
        act "(--check) would create $d/"
    else
        mkdir -p "$PROJECT_ROOT/$d" && act "created $d/"
    fi
done

CSV="$PROJECT_ROOT/data/training.1600000.processed.noemoticon.csv"
if [ -f "$CSV" ]; then
    ok "dataset present ($(du -h "$CSV" | cut -f1))"
else
    warn "dataset MISSING at data/training.1600000.processed.noemoticon.csv"
    warn "  It is not redistributable, so this script cannot fetch it without credentials."
    warn "  Kaggle CLI:  $PY -m pip install kaggle   # needs ~/.kaggle/kaggle.json"
    warn "               cd $PROJECT_ROOT/data && kaggle datasets download -d kazanova/sentiment140 && unzip sentiment140.zip"
    warn "  Or download from https://www.kaggle.com/datasets/kazanova/sentiment140 and copy it in."
    NEEDS_RESOURCE=1
fi

# -----------------------------------------------------------------------------
hdr "Summary"
# -----------------------------------------------------------------------------
if [ "$FAILED" = "1" ]; then
    printf "  ${RED}Setup incomplete${RST} — fix the FAIL lines above and re-run.\n\n"
    exit 1
fi

printf "  ${GRN}Environment ready.${RST}\n\n"
cat <<EOF
  Launch command for ALL notebooks (Parts A, B and C):

      cd $PROJECT_ROOT
      pyspark --packages $KAFKA_PACKAGE

  Start Kafka (broker + topics) with:

      bash $PROJECT_ROOT/start_kafka.sh

EOF
if grep -qF "$MARKER" "$BASHRC" 2>/dev/null; then
    printf "  ${YLW}Note:${RST} KAFKA_HOME was fixed in %s — run 'source %s'\n" "$BASHRC" "$BASHRC"
    printf "        (or open a new terminal) before using the \$KAFKA_HOME/bin scripts.\n\n"
fi
[ "$NEEDS_RESTART" = "1" ] && \
    printf "  ${YLW}Note:${RST} Jupyter config changed — restart any running Jupyter server\n        (Ctrl-C, then relaunch) so kernels pick up the project-root working directory.\n\n"
[ "$NEEDS_RESOURCE" = "1" ] && printf "  ${YLW}Note:${RST} the dataset still has to be supplied manually (see above).\n\n"
exit 0
