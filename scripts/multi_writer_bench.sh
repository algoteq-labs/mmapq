#!/usr/bin/env bash
# multi_writer_bench.sh — run the multi-writer self-loop benchmark as a matrix.
#
# N writer processes share one indexed queue. Each writer appends a message
# that carries its writer id and sequence number, then polls the same queue
# until its own message comes back, checking the other writers' messages on
# the way (see examples/multi_writer_bench.c). N = 1 is the uncontended zero
# point; N >= 2 adds the race for the next header index and the cross-core
# reads of the other writers' entries. Every run checks itself: a writer whose
# own message comes back at the wrong index, or whose view of another writer
# has a gap, fails the run, and the matrix stops.
#
# Usage (from the repository root):
#   make multi_writer_bench
#   bash scripts/multi_writer_bench.sh --cpus 5,7,9 --mapper-cpu 0 [options]
#
# Options (defaults in brackets):
#   --cpus LIST        writer cores, one per writer, distinct physical cores
#                      (no hyperthread siblings) [none: unpinned, with a warning]
#   --mapper-cpu M     core for the writers' mapper threads; every writer process
#                      has its own mapper, so use a housekeeping core, not an
#                      isolated one [-1: unpinned]
#   --ns "LIST"        writer counts to run                       ["1 2 3"]
#   --dirs "LIST"      queue base directories, one matrix column each
#                      [${BENCH_DIR:-/tmp}]
#   --iters I          measured iterations per writer             [10000000]
#   --warmup W         warm-up iterations per writer              [100000]
#   --size S           message bytes (>= 16)                      [64]
#   --repeats R        repeats of the whole matrix                [3]
#   --jitter "LIST"    random spin of 0..J ns before each iteration ["0 200"]
#                      (identical closed loops can fall into step; jitter
#                      makes the collision rate stop depending on luck)
#   --sync             synchronous mapping (no mapper threads)
#   --out DIR          output directory          [./mwb-out-<timestamp>]
#
# Each run gets a fresh queue directory under its base, deleted afterwards.
# Output: OUT/results.txt (one RESULT line per writer and a TOTAL line per
# run), OUT/runs/*.log, OUT/env.txt, and OUT/summary.txt (median across
# repeats; needs python3, skipped with a note if it is missing).
# Exit 0 only if every run's self-check passed.
set -u
export LC_ALL=C
cd "$(dirname "$0")/.."

CPUS=""; MAPPER=-1; NS="1 2 3"; DIRS="${BENCH_DIR:-/tmp}"; ITERS=10000000; WARMUP=100000
SIZE=64; REPEATS=3; JITTER="0 200"; SYNC=""; OUT=./mwb-out-$(date +%Y%m%d-%H%M%S)
refuse() { echo "REFUSE: $*" >&2; exit 2; }
while [ $# -gt 0 ]; do
    case "$1" in
        --cpus)       [ $# -ge 2 ] || refuse "--cpus needs a value"; CPUS=$2; shift 2 ;;
        --mapper-cpu) [ $# -ge 2 ] || refuse "--mapper-cpu needs a value"; MAPPER=$2; shift 2 ;;
        --ns)         [ $# -ge 2 ] || refuse "--ns needs a value"; NS=$2; shift 2 ;;
        --dirs)       [ $# -ge 2 ] || refuse "--dirs needs a value"; DIRS=$2; shift 2 ;;
        --iters)      [ $# -ge 2 ] || refuse "--iters needs a value"; ITERS=$2; shift 2 ;;
        --warmup)     [ $# -ge 2 ] || refuse "--warmup needs a value"; WARMUP=$2; shift 2 ;;
        --size)       [ $# -ge 2 ] || refuse "--size needs a value"; SIZE=$2; shift 2 ;;
        --repeats)    [ $# -ge 2 ] || refuse "--repeats needs a value"; REPEATS=$2; shift 2 ;;
        --jitter)     [ $# -ge 2 ] || refuse "--jitter needs a value"; JITTER=$2; shift 2 ;;
        --out)        [ $# -ge 2 ] || refuse "--out needs a value"; OUT=$2; shift 2 ;;
        --sync)       SYNC="--sync"; shift ;;
        -h|--help)    sed -n '2,40p' "$0"; exit 0 ;;
        *)            refuse "unknown argument $1 (see --help)" ;;
    esac
done

BIN=./multi_writer_bench
[ -x "$BIN" ] || refuse "$BIN not found. Run: make multi_writer_bench"

# ── preflight ────────────────────────────────────────────────────────────────
MAXN=0
for n in $NS; do
    case "$n" in ''|*[!0-9]*) refuse "--ns: '$n' is not a number";; esac
    [ "$n" -ge 1 ] && [ "$n" -le 16 ] || refuse "--ns: $n is outside 1..16"
    [ "$n" -gt "$MAXN" ] && MAXN=$n
done
[ "$MAXN" -ge 1 ] || refuse "--ns is empty"
CPU_ARG=()
if [ -n "$CPUS" ]; then
    IFS=, read -r -a CPU_ARR <<<"$CPUS"
    [ "${#CPU_ARR[@]}" -ge "$MAXN" ] || refuse "--cpus lists ${#CPU_ARR[@]} cores, the largest writer count is $MAXN"
    for ((i = 0; i < MAXN; i++)); do
        c=${CPU_ARR[$i]}
        [ -d "/sys/devices/system/cpu/cpu$c" ] || refuse "cpu $c does not exist"
        [ "$c" = "$MAPPER" ] && refuse "mapper cpu $MAPPER is also a writer cpu"
        for ((j = i + 1; j < MAXN; j++)); do
            d=${CPU_ARR[$j]}
            [ "$c" = "$d" ] && refuse "cpu $c listed twice"
            sib=$(cat "/sys/devices/system/cpu/cpu$c/topology/thread_siblings_list" 2>/dev/null || true)
            case ",$(echo "$sib" | tr '-' ',')," in
                *",$d,"*) refuse "cpus $c and $d are hyperthread siblings ($sib)";;
            esac
        done
    done
    CPU_ARG=(--cpus "$CPUS")
else
    echo "WARN: no --cpus: writers are unpinned, so the numbers are not comparable between runs"
fi
if [ "$(uname -m)" = x86_64 ]; then
    grep -q constant_tsc /proc/cpuinfo && grep -q nonstop_tsc /proc/cpuinfo \
        || refuse "the TSC is not invariant (constant_tsc / nonstop_tsc missing); times would be wrong"
fi
# one run at the largest N writes about MAXN * (iters + warmup) * (size + 4 + 8) bytes; ask for twice that
need=$(( MAXN * (ITERS + WARMUP) * (SIZE + 12) * 2 / 1024 / 1024 + 1 ))
for base in $DIRS; do
    mkdir -p "$base" || refuse "cannot create $base"
    free=$(df --output=avail -BM "$base" | tail -1 | tr -dc 0-9)
    [ "$free" -ge "$need" ] || refuse "$base has ${free} MB free; a run at N=$MAXN needs about ${need} MB (2x margin)"
done
GOV_WARN=""
if [ -n "$CPUS" ]; then
    for ((i = 0; i < MAXN; i++)); do
        g=$(cat "/sys/devices/system/cpu/cpu${CPU_ARR[$i]}/cpufreq/scaling_governor" 2>/dev/null || echo n/a)
        [ "$g" = performance ] || GOV_WARN="$GOV_WARN cpu${CPU_ARR[$i]}=$g"
    done
fi
[ -n "$GOV_WARN" ] && echo "WARN: governor not 'performance' on writer cores:$GOV_WARN (clock changes add noise)"
mkdir -p "$OUT/runs" || refuse "cannot create $OUT"
OUT=$(cd "$OUT" && pwd)

# ── environment record ──────────────────────────────────────────────────────
{
    echo "date: $(date -Is)"
    echo "repo: $(git rev-parse HEAD 2>/dev/null || echo 'not a git checkout') $(git status --porcelain 2>/dev/null | grep -q . && echo '(modified)')"
    echo "kernel: $(uname -r) $(uname -m)"
    echo "cpus: ${CPUS:-unpinned} mapper: $MAPPER ns: $NS jitter: $JITTER iters: $ITERS warmup: $WARMUP size: $SIZE repeats: $REPEATS mode: ${SYNC:-async}"
    echo "governor warning:${GOV_WARN:- none}"
    grep -m1 'model name' /proc/cpuinfo
    echo "isolated: $(cat /sys/devices/system/cpu/isolated 2>/dev/null)"
    for base in $DIRS; do echo "dir: $(df -hT "$base" | tail -1)"; done
    sha256sum "$BIN" examples/multi_writer_bench.c
} > "$OUT/env.txt" 2>&1
echo "== environment: $OUT/env.txt"

# ── matrix ──────────────────────────────────────────────────────────────────
RES="$OUT/results.txt"; : > "$RES"
run() {   # run <n> <jitter> <base> <dirlabel> <logname>
    local n=$1 j=$2 base=$3 dl=$4 log="$OUT/runs/$5.log" q rc t
    q=$(mktemp -d "$base/mwq.XXXXXX") || refuse "cannot create a queue directory under $base"
    "$BIN" --n "$n" --iters "$ITERS" --warmup "$WARMUP" --size "$SIZE" --dir "$q" \
        "${CPU_ARG[@]}" --mapper-cpu "$MAPPER" --label "$dl" --jitter-ns "$j" $SYNC > "$log" 2>&1
    rc=$?
    rm -rf -- "$q"
    grep -E '^(RESULT|TOTAL) ' "$log" | sed "s/^/run=$(basename "$log" .log) /" >> "$RES"
    t=$(grep '^TOTAL ' "$log" | sed 's/^TOTAL //')
    printf '%-24s %s\n' "$(basename "$log" .log)" "${t:-no TOTAL line (rc=$rc)}"
    if [ "$rc" -ne 0 ]; then
        echo "FAIL: $log (rc=$rc): the self-check or a library call failed; the matrix stops here"
        exit 1
    fi
}
echo "== matrix: repeats=$REPEATS ns=[$NS] jitter=[$JITTER] dirs=[$DIRS]"
for ((r = 1; r <= REPEATS; r++)); do
    for n in $NS; do
        for j in $JITTER; do
            k=0
            for base in $DIRS; do
                k=$((k + 1))
                run "$n" "$j" "$base" "d$k" "r$r-n$n-j$j-d$k"
            done
        done
    done
done

# ── summary: per (dir, jitter, n), median across repeats of the mean over writers ──
if ! command -v python3 >/dev/null 2>&1; then
    echo "NOTE: python3 not found; no summary (the per-run results are in $RES)"
    echo "== done: $OUT"
    exit 0
fi
python3 -I - "$RES" "$DIRS" > "$OUT/summary.txt" <<'EOF'
import sys, statistics as st
from collections import defaultdict
dirs = sys.argv[2].split()
runs = defaultdict(lambda: defaultdict(list))       # (dir, jitter, n) -> run -> [writer dicts]
tot = defaultdict(list)
for line in open(sys.argv[1]):
    f = dict(kv.split('=', 1) for kv in line.split() if '=' in kv)
    key = (f['label'], int(f.get('jitter', 0)), int(f['n']))
    if line.split()[1] == 'TOTAL':
        tot[key].append(float(f['tput']))
    else:
        runs[key][f['run']].append(f)
cols = ['app_p50', 'app_p99', 'app_p999', 'it_p50', 'it_p99', 'it_p999', 'skipped_per_iter']
print('%-4s %6s %2s %4s %10s ' % ('dir', 'jitter', 'n', 'runs', 'Mmsg/s') + ' '.join('%9s' % c for c in cols))
detail = []
for key in sorted(runs):
    rk = sorted(runs[key], key=lambda r: int(r.split('-')[0][1:]))
    per_run = [{c: st.mean(float(w[c]) for w in runs[key][r]) for c in cols} for r in rk]
    med = {c: st.median(r[c] for r in per_run) for c in cols}
    print('%-4s %6d %2d %4d %10.2f ' % (key[0], key[1], key[2], len(per_run), st.median(tot[key]) / 1e6)
          + ' '.join('%9.2f' % med[c] for c in cols))
    detail.append('%-4s j=%-4d n=%d  it_p50 per run: %s' % (
        key[0], key[1], key[2], ' '.join('%.0f' % r['it_p50'] for r in per_run)))
print('\nPer run, in repeat order (mean over writers): look for two modes before trusting a median.')
print('\n'.join(detail))
print('\nDirectories: ' + '  '.join('d%d=%s' % (i + 1, d) for i, d in enumerate(dirs)))
print('Times in ns. app = the append call; it = append + poll until the own message is seen')
print('(the jitter spin excluded); skipped_per_iter = other writers\' entries read per iteration;')
print('Mmsg/s = total throughput over all writers (includes the jitter spin).')
EOF
cat "$OUT/summary.txt"
echo "== done: $OUT (results.txt, summary.txt, env.txt, runs/)"
