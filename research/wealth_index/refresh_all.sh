#!/bin/bash
# refresh_all.sh: rerun every script the menagerie reads, rebuild it, then run
# the health check. Started monthly by the user timer wealth-index-refresh.timer;
# fine to run by hand too.
#
# One script failing doesn't stop the rest: its rows just keep their old values,
# and health.py reports them as behind. Exits 1 if any script or the health check
# failed, so the systemd unit shows as failed.
set -uo pipefail
cd "$(dirname "$(readlink -f "$0")")" || exit 1
PY="${PYTHON:-$HOME/claude/env_claude/bin/python3}"
export MPLBACKEND=Agg PYTHONUNBUFFERED=1
mkdir -p logs
exec 9> logs/.lock
flock -n 9 || { echo "another refresh is already running"; exit 1; }
LOG="logs/refresh_$(date +%Y-%m-%d_%H%M).log"
exec > >(tee -a "$LOG") 2>&1

failed=()
run() {
    local t0=$SECONDS
    echo; echo "=== $1  $(date '+%F %T')"
    if timeout 900 "$PY" -W ignore "$1.py"; then echo "--- $1 ok ($((SECONDS - t0))s)"
    else echo "--- $1 FAILED (exit $?, $((SECONDS - t0))s)"; failed+=("$1"); fi
}
# credit reads delay's output; menagerie reads everything; health reads menagerie
for s in contraction corp delay credit fertility wealth gold retail \
         california california_fast cdtfa_annual menagerie health; do run "$s"; done

echo
if ((${#failed[@]})); then
    msg="needs attention: ${failed[*]}"
    echo "DONE, $msg"
    notify-send -u normal "Wealth index refresh" "$msg (see research/wealth_index/$LOG)" 2>/dev/null || true
    exit 1
fi
echo "DONE, all ok"
