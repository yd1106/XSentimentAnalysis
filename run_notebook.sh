#!/usr/bin/env bash
# =============================================================================
# run_notebook.sh — execute a notebook headlessly, correctly.
#
# Why this exists rather than plain `jupyter nbconvert --execute`:
# nbconvert starts the kernel in the NOTEBOOK's directory, the Spark JVM freezes
# that as `user.dir`, and every relative path ("data/...", "models/...") then
# resolves under notebooks/. This wrapper pins the kernel's working directory to
# the project root, so Python and the JVM agree and the contracts' relative paths
# work exactly as they do in the browser.
#
#   bash run_notebook.sh notebooks/A_model_training.ipynb
#   bash run_notebook.sh --kafka notebooks/C_streaming_analytics.ipynb
#   bash run_notebook.sh --timeout 7200 notebooks/A_model_training.ipynb
#
# The executed copy (with all output) is written to runs/<name>-<stamp>.ipynb;
# the source notebook is never modified.
#
# NOTE: notebooks that loop forever — Part B's producer loop, Part C's display
# loop — will run until the cell timeout. Bound them first (run_producer takes
# `duration_seconds` / `max_messages`) or expect the timeout to stop them.
# =============================================================================

set -uo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TIMEOUT=3600
PACKAGES=""
NB=""

while [ $# -gt 0 ]; do
    case "$1" in
        --kafka)    PACKAGES="--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0"; shift ;;
        --packages) PACKAGES="--packages $2"; shift 2 ;;
        --timeout)  TIMEOUT="$2"; shift 2 ;;
        -h|--help)  sed -n '2,25p' "${BASH_SOURCE[0]}"; exit 0 ;;
        *)          NB="$1"; shift ;;
    esac
done

if [ -z "$NB" ]; then
    echo "usage: bash run_notebook.sh [--kafka] [--timeout SECONDS] <notebook.ipynb>" >&2
    exit 2
fi
if [ ! -f "$NB" ]; then
    echo "no such notebook: $NB" >&2
    exit 2
fi

mkdir -p "$PROJECT_ROOT/runs"
BASE="$(basename "$NB" .ipynb)"
OUT="$PROJECT_ROOT/runs/${BASE}-$(date +%Y%m%d-%H%M%S).ipynb"
DRIVER="$(mktemp -t nbrun-XXXXXX.py)"

cat > "$DRIVER" <<'PYEOF'
import sys, nbformat
from nbconvert.preprocessors import ExecutePreprocessor, CellExecutionError

src, out, cwd, timeout = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
nb = nbformat.read(src, as_version=4)
ep = ExecutePreprocessor(timeout=timeout, kernel_name="python3", allow_errors=False)

status = 0
try:
    # resources.metadata.path sets the KERNEL's working directory. This is the
    # whole point of the wrapper: the Spark JVM inherits it, so relative paths
    # resolve from the project root instead of from notebooks/.
    ep.preprocess(nb, {"metadata": {"path": cwd}})
    print("\n=== notebook completed ===")
except CellExecutionError as e:
    status = 1
    print("\n=== CELL FAILED ===\n%s" % str(e)[-2500:])
except TimeoutError as e:
    status = 2
    print("\n=== TIMED OUT after %ds ===\n%s" % (timeout, e))
finally:
    nbformat.write(nb, out)
    print("executed copy written to: %s" % out)
sys.exit(status)
PYEOF

echo "  notebook : $NB"
echo "  kernel cwd: $PROJECT_ROOT"
echo "  timeout  : ${TIMEOUT}s per cell"
[ -n "$PACKAGES" ] && echo "  spark    : $PACKAGES"
echo

cd "$PROJECT_ROOT" || exit 1
PYSPARK_DRIVER_PYTHON="$(command -v python || command -v python3)" \
PYSPARK_DRIVER_PYTHON_OPTS="$DRIVER $NB $OUT $PROJECT_ROOT $TIMEOUT" \
pyspark $PACKAGES
STATUS=$?

rm -f "$DRIVER"
exit $STATUS
