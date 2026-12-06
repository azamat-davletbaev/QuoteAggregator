#!/usr/bin/env bash
# Start (or stop) the three exchange simulators used by the Aggregator.
#
# start (default): builds the solution ONCE, then launches three Simulator
# processes straight from the built dll - so the recorded PID is the real
# simulator process, not a `dotnet run` wrapper:
#     alpha -> 9001, beta -> 9002, gamma -> 9003
# Each PID is appended to scripts/sims.pids; output goes to scripts/logs/.
#
# stop: kills every PID listed in scripts/sims.pids and removes the file.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
SCRIPT_DIR="$ROOT/scripts"
PID_FILE="$SCRIPT_DIR/sims.pids"
LOG_DIR="$SCRIPT_DIR/logs"
SOLUTION="$ROOT/QuoteAggregator.slnx"
CONFIGURATION="${CONFIGURATION:-Debug}"
RATE="${RATE:-300}"

usage() {
  cat <<'EOF'
Usage: scripts/run-sims.sh [start|stop] [options]

  start (default)             build once, then launch alpha:9001, beta:9002, gamma:9003
  stop                        kill the PIDs recorded in scripts/sims.pids

Options:
  -c, --configuration <cfg>   build configuration (default: Debug)
  -r, --rate <n>              ticks per second per feed (default: 300)
      --dry-run               print the commands without building or starting
  -h, --help                  show this help
EOF
}

find_dll() {
  local bin="$ROOT/src/Simulator/bin/$CONFIGURATION"
  if [[ ! -d "$bin" ]]; then
    echo "Simulator output not found: $bin (build the solution first)" >&2
    return 1
  fi

  local dll
  dll="$(find "$bin" -type f -name 'Simulator.dll' -print -quit 2>/dev/null || true)"
  if [[ -z "$dll" ]]; then
    echo "Simulator.dll not found under $bin (build the solution first)" >&2
    return 1
  fi

  printf '%s\n' "$dll"
}

stop_sims() {
  if [[ ! -f "$PID_FILE" ]]; then
    echo "No simulators to stop ($PID_FILE not found)."
    return 0
  fi

  local proc_pid
  while IFS= read -r proc_pid; do
    [[ "$proc_pid" =~ ^[0-9]+$ ]] || continue

    if ! kill -0 "$proc_pid" 2>/dev/null; then
      echo "PID $proc_pid is no longer running."
      continue
    fi

    # Simulators keep no state worth draining: SIGTERM, then SIGKILL if needed.
    kill "$proc_pid" 2>/dev/null || true
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      kill -0 "$proc_pid" 2>/dev/null || break
      sleep 0.2
    done

    if kill -0 "$proc_pid" 2>/dev/null; then
      kill -9 "$proc_pid" 2>/dev/null || true
      echo "Force-killed PID $proc_pid."
    else
      echo "Stopped PID $proc_pid."
    fi
  done <"$PID_FILE"

  rm -f "$PID_FILE"
}

start_sims() {
  if ! command -v dotnet >/dev/null 2>&1; then
    echo "'dotnet' was not found on PATH." >&2
    return 1
  fi

  if [[ -f "$PID_FILE" ]]; then
    echo "Stopping previously started simulators ($PID_FILE)."
    stop_sims
  fi

  if [[ "$dry_run" -eq 0 ]]; then
    echo "Building solution ($CONFIGURATION) ..."
    dotnet build "$SOLUTION" -c "$CONFIGURATION" -v q --nologo
    mkdir -p "$LOG_DIR"
  fi

  local dll
  dll="$(find_dll)"

  local spec format port sim_pid
  for spec in "alpha:9001" "beta:9002" "gamma:9003"; do
    format="${spec%%:*}"
    port="${spec##*:}"

    if [[ "$dry_run" -eq 1 ]]; then
      echo "dotnet \"$dll\" --format $format --port $port --rate $RATE  # dry run"
      continue
    fi

    nohup dotnet "$dll" --format "$format" --port "$port" --rate "$RATE" \
      >"$LOG_DIR/$format.out.log" 2>"$LOG_DIR/$format.err.log" &
    sim_pid=$!
    printf '%s\n' "$sim_pid" >>"$PID_FILE"
    echo "Started $format on port $port (PID $sim_pid)"
  done

  if [[ "$dry_run" -eq 1 ]]; then
    echo "Dry run: nothing was built or started."
    return 0
  fi

  echo "PIDs recorded in $PID_FILE"
  echo "Logs: $LOG_DIR"
  echo "Stop with: scripts/run-sims.sh stop"
}

command_name="start"
dry_run=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    start | stop)
      command_name="$1"
      shift
      ;;
    -c | --configuration)
      CONFIGURATION="${2:?$1 needs a value}"
      shift 2
      ;;
    -r | --rate)
      RATE="${2:?$1 needs a value}"
      shift 2
      ;;
    --dry-run)
      dry_run=1
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ "$command_name" == "stop" ]]; then
  stop_sims
  exit 0
fi

start_sims
