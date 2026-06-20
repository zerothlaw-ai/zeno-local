#!/usr/bin/env bash
#
# start.sh — quickly start the zeno-local server (the Zeno Compute Protocol
# endpoint that runs the user's local humex for zeno's Compute mode).
#
# Idempotent: creates a virtualenv if needed, installs zeno-local editable
# (which pulls humex), then runs the server on 127.0.0.1:8900. Point a
# browser-mode zeno at it via Compute → Converters source = "Local" (or open
# zeno with ?localUrl=http://localhost:8900 if you changed the port).
#
# Env overrides:
#   PORT=8900            port to listen on
#   HOST=127.0.0.1       interface to bind (keep loopback unless you know why)
#   CORS_ORIGIN='*'      allowed browser origin (e.g. https://zeno.dev.zerothlaw.io)
#   VENV=.venv           virtualenv to use/create (point at an existing one to reuse it,
#                        e.g. VENV=../zeno/.venv to reuse zeno's venv + its converters)
#   PYTHON=python3.11    interpreter used to create the venv
#
# Convert needs converter plugins installed in the same venv, e.g.:
#   .venv/bin/pip install -e ../humex/converters/lafan    # .csv      (light: pandas)
#   .venv/bin/pip install -e ../humex/converters/droid    # .parquet  (pyarrow)
#   .venv/bin/pip install -e ../humex/converters/waymo    # .tfrecord (TensorFlow, big)
#
# Examples:
#   scripts/start.sh
#   PORT=9100 scripts/start.sh
#   VENV=../zeno/.venv scripts/start.sh

set -euo pipefail
cd "$(dirname "$0")/.."

PORT="${PORT:-8900}"
HOST="${HOST:-127.0.0.1}"
CORS_ORIGIN="${CORS_ORIGIN:-*}"
VENV="${VENV:-.venv}"
PYTHON="${PYTHON:-python3.11}"

# 1) venv + install (skipped when the venv already has the zeno-local CLI).
if [ ! -x "$VENV/bin/zeno-local" ]; then
  if [ ! -d "$VENV" ]; then
    command -v "$PYTHON" >/dev/null 2>&1 || PYTHON=python3
    echo "[zeno-local] creating venv at $VENV ($PYTHON)"
    "$PYTHON" -m venv "$VENV"
  fi
  echo "[zeno-local] installing zeno-local (editable) + humex into $VENV …"
  "$VENV/bin/pip" install --quiet --upgrade pip
  "$VENV/bin/pip" install --quiet -e .
fi

# 2) banner — show where it listens and which converters are available.
CONVERTERS="$("$VENV/bin/python" -c "from humex.converters.registry import converters as c; print(', '.join(c()) or 'none — see this script header to add some')" 2>/dev/null || echo '(humex not importable)')"
cat <<EOF

======================================================================
  zeno-local — local humex compute server (Zeno Compute Protocol)

  listening on:  http://$HOST:$PORT
  converters:    $CONVERTERS

  Use from zeno (browser mode): Compute → Converters source = "Local".
  Changed the port? open zeno with ?localUrl=http://$HOST:$PORT
  Ctrl-C to stop.
======================================================================

EOF

# 3) run (replace the shell with the server).
exec "$VENV/bin/zeno-local" --host "$HOST" --port "$PORT" --cors-origin "$CORS_ORIGIN"
