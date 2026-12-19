#!/usr/bin/env bash
# mktsim_fatal_signal.sh — pin mktsim's fatal-signal report (release notes:
# "mktsim reports the file and offset for fatal SIGBUS or SIGSEGV").
#
# Runs a built mktsim that blocks (`gwload` on a FIFO with no writer, so it
# waits inside fopen), delivers SIGSEGV and then SIGBUS, and checks:
#   - the report header line on stderr: "FATAL SIG… pid=<pid> tid=<n> si_code=…"
#     with the thread name;
#   - the exit status is still the signal's (the handler re-raises with the
#     default action), i.e. 128 + signal number in the shell.
# A signal sent from outside carries no fault address, so the /proc/self/maps
# lookup lines are not exercised here; that needs a real fault inside mktsim.
#
# Lives outside torture/ on purpose: torture/ is part of the soak class.
#
# Usage: test/mktsim_fatal_signal.sh            (builds mktsim with make)
# Env:   MKTSIM_BIN=<path> skips the build (used by the negative control).
# Exit:  0 pass, 1 fail.
set -euo pipefail
cd "$(dirname "$0")/.."

BIN="${MKTSIM_BIN:-}"
if [ -z "$BIN" ]; then
    make -s mktsim >/dev/null
    BIN=torture/mktsim/mktsim
fi
[ -x "$BIN" ] || { echo "FAIL: no executable mktsim at $BIN"; exit 1; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fail=0

for sig in SEGV BUS; do
    fifo="$work/log.$sig"
    mkfifo "$fifo"
    "$BIN" gwload "$fifo" 2>"$work/err.$sig" >/dev/null &
    pid=$!
    # Wait until the process is blocked in the FIFO open (or give up).
    for _ in $(seq 1 100); do
        state=$(awk '{print $3}' "/proc/$pid/stat" 2>/dev/null || echo X)
        [ "$state" = S ] && break
        sleep 0.05
    done
    kill -s "$sig" "$pid"
    set +e
    wait "$pid"
    status=$?
    set -e
    num=$(kill -l "$sig")
    want=$((128 + num))
    if [ "$status" -ne "$want" ]; then
        echo "FAIL SIG$sig: exit status $status, want $want (death by the signal)"
        fail=1
    fi
    if ! grep -Eq "^FATAL SIG$sig pid=$pid tid=[0-9]+ si_code=-?[0-9]+ addr=0x[0-9a-f]{16}( thread=.+)?$" "$work/err.$sig"; then
        echo "FAIL SIG$sig: no report line for pid $pid; stderr was:"
        sed 's/^/  | /' "$work/err.$sig"
        fail=1
    else
        echo "ok SIG$sig: report line present, exit status $status"
    fi
    rm -f "$fifo"
done

if [ "$fail" -ne 0 ]; then echo "mktsim fatal-signal report: FAIL"; exit 1; fi
echo "mktsim fatal-signal report: PASS"
