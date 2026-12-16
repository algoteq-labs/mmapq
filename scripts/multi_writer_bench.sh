#!/usr/bin/env bash
# multi_writer_bench.sh — run the multi-writer benchmark as a matrix, in one of
# three modes (see examples/multi_writer_bench.c for all three).
#
# --mode selfloop (default): N writer processes share one indexed queue. Each
# writer appends a message that carries its writer id and sequence number,
# then polls the same queue until its own message comes back, checking the
# other writers' messages on the way. N = 1 is the uncontended zero point;
# N >= 2 adds the race for the next header index and the cross-core reads of
# the other writers' entries.
#
# --mode rate: N producer processes append on a schedule (a named profile,
# below); one consumer process polls the queue and measures each message's
# latency from its scheduled send time, so a producer that falls behind shows
# up as latency (no coordinated omission). The send lag (actual minus
# scheduled send time) shows whether the producers kept to the schedule.
#
# --mode append: N writer processes append as fast as they can, with no
# reader; the run reports messages/s and MB/s per writer and in all. Then the
# queue is opened again as a new instance and read back in full. --region
# sets the queue's region size: a small one (65536) grows the files often and
# so stresses concurrent file growth.
#
# Every run checks itself (selfloop: each writer's own message at the index
# the append returned, every other writer's messages gap-free and in order;
# rate: every producer's messages complete, gap-free and in order; append:
# indices contiguous from 0, every writer's sequence complete and in order,
# every payload byte) and a failed check stops the matrix.
#
# Usage (from the repository root):
#   make multi_writer_bench
#   bash scripts/multi_writer_bench.sh --cpus 5,7,9 --mapper-cpu 0 [options]
#   bash scripts/multi_writer_bench.sh --mode rate --ns 2 --cpus 5,7,9 --mapper-cpu 0 \
#       --profile constant:rate=1M --profile poisson:rate=1M --profile ramp:from=100k,to=4M,over=20s
#   bash scripts/multi_writer_bench.sh --mode append --ns "1 2 3" --cpus 5,7,9 --mapper-cpu 0
#   bash scripts/multi_writer_bench.sh --mode append --region 65536 --sync --repeats 10   # growth stress
#
# Options (defaults in brackets):
#   --mode M           selfloop, rate or append                   [selfloop]
#   --cpus LIST        cores, distinct physical cores (no hyperthread siblings):
#                      selfloop, append: one per writer; rate: one per producer,
#                      then the consumer's [none: unpinned, with a warning]
#   --mapper-cpu M     core for the mapper threads; every process has its own
#                      mapper, so use a housekeeping core, not an isolated one
#                      [-1: unpinned]
#   --ns "LIST"        writer / producer counts to run            ["1 2 3"]
#   --dirs "LIST"      queue base directories, one matrix column each
#                      [${BENCH_DIR:-/tmp}]
#   --iters I          measured messages per writer / producer
#                      [selfloop 10000000, rate 1000000, append 10000000;
#                      ramp derives its own]
#   --warmup W         warm-up messages per writer / producer
#                      [selfloop 100000, rate 10000, append 100000]
#   --size S           message bytes    [64; selfloop >= 16, rate >= 40, append >= 32]
#   --region R         append: the queue's region size, a multiple of 32768
#                      [4194304, the default]
#   --full-payload     append: every message's middle bytes depend on its
#                      sequence number (generated in the timed loop): slower,
#                      for corruption hunting, not throughput figures
#   --repeats R        repeats of the whole matrix                [3]
#   --jitter "LIST"    selfloop: random spin of 0..J ns before each iteration
#                      ["0 200"] (identical closed loops can fall into step;
#                      jitter makes the collision rate stop depending on luck)
#   --profile SPEC     rate: a send schedule; repeat to run several [none: required]
#                        constant:rate=R              evenly spaced
#                        poisson:rate=R[,seed=S]      random gaps averaging 1/R
#                        burst:rate=R,size=K          K back to back, average R
#                        ramp:from=R1,to=R2,over=T[,steps=K]
#                                                     K steps (default 10), results per step
#                      rates per producer, messages/s, k / M / G allowed;
#                      durations ns / us / ms / s
#   --sync             synchronous mapping (no mapper threads)
#   --out DIR          output directory          [./mwb-out-<timestamp>]
#
# Each run gets a fresh queue directory under its base, deleted afterwards.
# Output: OUT/results.txt (the RESULT / RRESULT lines and a TOTAL line per
# run), OUT/runs/*.log, OUT/env.txt, and OUT/summary.txt (median across
# repeats; needs python3, skipped with a note if it is missing).
# Exit 0 only if every run's self-check passed.
set -u
export LC_ALL=C
cd "$(dirname "$0")/.."

MODE=selfloop; CPUS=""; MAPPER=-1; NS="1 2 3"; DIRS="${BENCH_DIR:-/tmp}"; ITERS=""; WARMUP=""
SIZE=64; REPEATS=3; JITTER="0 200"; SYNC=""; OUT=./mwb-out-$(date +%Y%m%d-%H%M%S); REGION=""; FULL=""
PROFILES=()
refuse() { echo "REFUSE: $*" >&2; exit 2; }
while [ $# -gt 0 ]; do
    case "$1" in
        --mode)       [ $# -ge 2 ] || refuse "--mode needs a value"; MODE=$2; shift 2 ;;
        --cpus)       [ $# -ge 2 ] || refuse "--cpus needs a value"; CPUS=$2; shift 2 ;;
        --mapper-cpu) [ $# -ge 2 ] || refuse "--mapper-cpu needs a value"; MAPPER=$2; shift 2 ;;
        --ns)         [ $# -ge 2 ] || refuse "--ns needs a value"; NS=$2; shift 2 ;;
        --dirs)       [ $# -ge 2 ] || refuse "--dirs needs a value"; DIRS=$2; shift 2 ;;
        --iters)      [ $# -ge 2 ] || refuse "--iters needs a value"; ITERS=$2; shift 2 ;;
        --warmup)     [ $# -ge 2 ] || refuse "--warmup needs a value"; WARMUP=$2; shift 2 ;;
        --size)       [ $# -ge 2 ] || refuse "--size needs a value"; SIZE=$2; shift 2 ;;
        --repeats)    [ $# -ge 2 ] || refuse "--repeats needs a value"; REPEATS=$2; shift 2 ;;
        --jitter)     [ $# -ge 2 ] || refuse "--jitter needs a value"; JITTER=$2; shift 2 ;;
        --profile)    [ $# -ge 2 ] || refuse "--profile needs a value"; PROFILES+=("$2"); shift 2 ;;
        --out)        [ $# -ge 2 ] || refuse "--out needs a value"; OUT=$2; shift 2 ;;
        --region)     [ $# -ge 2 ] || refuse "--region needs a value"; REGION=$2; shift 2 ;;
        --sync)       SYNC="--sync"; shift ;;
        --full-payload) FULL="--full-payload"; shift ;;
        -h|--help)    sed -n '2,79p' "$0"; exit 0 ;;
        *)            refuse "unknown argument $1 (see --help)" ;;
    esac
done
case "$MODE" in
    selfloop) [ ${#PROFILES[@]} -eq 0 ] || refuse "--profile is for --mode rate"
              ITERS=${ITERS:-10000000}; WARMUP=${WARMUP:-100000} ;;
    rate)     [ ${#PROFILES[@]} -ge 1 ] || refuse "--mode rate needs at least one --profile"
              ITERS=${ITERS:-1000000}; WARMUP=${WARMUP:-10000} ;;
    append)   [ ${#PROFILES[@]} -eq 0 ] || refuse "--profile is for --mode rate"
              ITERS=${ITERS:-10000000}; WARMUP=${WARMUP:-100000}; REGION=${REGION:-4194304}
              case "$REGION" in ''|*[!0-9]*) refuse "--region: '$REGION' is not a number";; esac
              [ "$REGION" -ge 32768 ] && [ $((REGION % 32768)) -eq 0 ] && [ "$REGION" -le 1073741824 ] \
                  || refuse "--region $REGION: a multiple of 32768, at most 1 GB" ;;
    *)        refuse "--mode is selfloop, rate or append" ;;
esac
[ -z "$REGION" ] || [ "$MODE" = append ] || refuse "--region is for --mode append"
[ -z "$FULL" ] || [ "$MODE" = append ] || refuse "--full-payload is for --mode append"

BIN=./multi_writer_bench
[ -x "$BIN" ] || refuse "$BIN not found. Run: make multi_writer_bench"
for p in "${PROFILES[@]}"; do
    e=$("$BIN" --check-profile "$p" 2>&1) || refuse "--profile $p: ${e#--profile: }"
done

# ── preflight ────────────────────────────────────────────────────────────────
MAXN=0
for n in $NS; do
    case "$n" in ''|*[!0-9]*) refuse "--ns: '$n' is not a number";; esac
    [ "$n" -ge 1 ] && [ "$n" -le 16 ] || refuse "--ns: $n is outside 1..16"
    [ "$n" -gt "$MAXN" ] && MAXN=$n
done
[ "$MAXN" -ge 1 ] || refuse "--ns is empty"
NPROC=$MAXN; [ "$MODE" = rate ] && NPROC=$((MAXN + 1))     # processes that busy-wait
CPU_ARG=()
if [ -n "$CPUS" ]; then
    IFS=, read -r -a CPU_ARR <<<"$CPUS"
    [ "${#CPU_ARR[@]}" -ge "$NPROC" ] || refuse "--cpus lists ${#CPU_ARR[@]} cores; the largest run needs $NPROC ($( [ "$MODE" = rate ] && echo "$MAXN producers + the consumer" || echo "$MAXN writers"))"
    for ((i = 0; i < NPROC; i++)); do
        c=${CPU_ARR[$i]}
        [ -d "/sys/devices/system/cpu/cpu$c" ] || refuse "cpu $c does not exist"
        [ "$c" = "$MAPPER" ] && refuse "mapper cpu $MAPPER is also a benchmark cpu"
        for ((j = i + 1; j < NPROC; j++)); do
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
    echo "WARN: no --cpus: processes are unpinned, so the numbers are not comparable between runs"
fi
if [ "$NPROC" -ge "$(nproc)" ]; then
    echo "WARN: the largest run has $NPROC busy-waiting processes and this machine $(nproc) CPUs; with the mapper threads they will share CPUs, and the results measure the scheduler"
fi
if [ "$(uname -m)" = x86_64 ] && [ "$MODE" = selfloop ]; then
    grep -q constant_tsc /proc/cpuinfo && grep -q nonstop_tsc /proc/cpuinfo \
        || refuse "the TSC is not invariant (constant_tsc / nonstop_tsc missing); times would be wrong"
fi
# one run at the largest N writes about MAXN * (iters + warmup) * (size + 12) bytes; ask for twice that
need=$(( MAXN * (ITERS + WARMUP) * (SIZE + 12) * 2 / 1024 / 1024 + 1 ))
for base in $DIRS; do
    mkdir -p "$base" || refuse "cannot create $base"
    free=$(df --output=avail -BM "$base" | tail -1 | tr -dc 0-9)
    [ "$free" -ge "$need" ] || refuse "$base has ${free} MB free; a run at N=$MAXN needs about ${need} MB (2x margin)"
done
GOV_WARN=""
if [ -n "$CPUS" ]; then
    for ((i = 0; i < NPROC; i++)); do
        g=$(cat "/sys/devices/system/cpu/cpu${CPU_ARR[$i]}/cpufreq/scaling_governor" 2>/dev/null || echo n/a)
        [ "$g" = performance ] || GOV_WARN="$GOV_WARN cpu${CPU_ARR[$i]}=$g"
    done
fi
[ -n "$GOV_WARN" ] && echo "WARN: governor not 'performance' on the benchmark cores:$GOV_WARN (clock changes add noise)"
mkdir -p "$OUT/runs" || refuse "cannot create $OUT"
OUT=$(cd "$OUT" && pwd)

# ── environment record ──────────────────────────────────────────────────────
{
    echo "date: $(date -Is)"
    echo "repo: $(git rev-parse HEAD 2>/dev/null || echo 'not a git checkout') $(git status --porcelain 2>/dev/null | grep -q . && echo '(modified)')"
    echo "kernel: $(uname -r) $(uname -m)"
    echo "mode: $MODE cpus: ${CPUS:-unpinned} mapper: $MAPPER ns: $NS iters: $ITERS warmup: $WARMUP size: $SIZE repeats: $REPEATS mapping: ${SYNC:-async}${REGION:+ region: $REGION}"
    [ "$MODE" = selfloop ] && echo "jitter: $JITTER"
    for p in "${PROFILES[@]}"; do echo "profile: $p"; done
    echo "governor warning:${GOV_WARN:- none}"
    grep -m1 'model name' /proc/cpuinfo
    echo "isolated: $(cat /sys/devices/system/cpu/isolated 2>/dev/null)"
    for base in $DIRS; do echo "dir: $(df -hT "$base" | tail -1)"; done
    sha256sum "$BIN" examples/multi_writer_bench.c
} > "$OUT/env.txt" 2>&1
echo "== environment: $OUT/env.txt"

# ── matrix ──────────────────────────────────────────────────────────────────
RES="$OUT/results.txt"; : > "$RES"
run() {   # run <dirlabel> <base> <logname> <args...>
    local dl=$1 base=$2 log="$OUT/runs/$3.log" q rc t; shift 3
    q=$(mktemp -d "$base/mwq.XXXXXX") || refuse "cannot create a queue directory under $base"
    "$BIN" "$@" --iters "$ITERS" --warmup "$WARMUP" --size "$SIZE" --dir "$q" \
        "${CPU_ARG[@]}" --mapper-cpu "$MAPPER" --label "$dl" $SYNC > "$log" 2>&1
    rc=$?
    rm -rf -- "$q"
    grep -E '^(RESULT|RRESULT|ARESULT|TOTAL) ' "$log" | sed "s/^/run=$(basename "$log" .log) /" >> "$RES"
    t=$(grep '^TOTAL ' "$log" | sed 's/^TOTAL //')
    printf '%-28s %s\n' "$(basename "$log" .log)" "${t:-no TOTAL line (rc=$rc)}"
    if [ "$rc" -ne 0 ]; then
        echo "FAIL: $log (rc=$rc): the self-check or a library call failed; the matrix stops here"
        exit 1
    fi
}
if [ "$MODE" = selfloop ]; then
    echo "== matrix: mode=selfloop repeats=$REPEATS ns=[$NS] jitter=[$JITTER] dirs=[$DIRS]"
    for ((r = 1; r <= REPEATS; r++)); do
        for n in $NS; do
            for j in $JITTER; do
                k=0
                for base in $DIRS; do
                    k=$((k + 1))
                    run "d$k" "$base" "r$r-n$n-j$j-d$k" --n "$n" --jitter-ns "$j"
                done
            done
        done
    done
elif [ "$MODE" = append ]; then
    echo "== matrix: mode=append repeats=$REPEATS ns=[$NS] region=$REGION payload=$([ -n "$FULL" ] && echo full || echo fixed) dirs=[$DIRS]"
    for ((r = 1; r <= REPEATS; r++)); do
        for n in $NS; do
            k=0
            for base in $DIRS; do
                k=$((k + 1))
                run "d$k" "$base" "r$r-n$n-d$k" --mode append --n "$n" --region "$REGION" $FULL
            done
        done
    done
else
    echo "== matrix: mode=rate repeats=$REPEATS ns=[$NS] profiles=[${PROFILES[*]}] dirs=[$DIRS]"
    for ((r = 1; r <= REPEATS; r++)); do
        for n in $NS; do
            pi=0
            for p in "${PROFILES[@]}"; do
                pi=$((pi + 1)); k=0
                for base in $DIRS; do
                    k=$((k + 1))
                    run "d$k" "$base" "r$r-n$n-p$pi-d$k" --mode rate --n "$n" --profile "$p"
                done
            done
        done
    done
fi

# ── summary: median across repeats ──────────────────────────────────────────
if ! command -v python3 >/dev/null 2>&1; then
    echo "NOTE: python3 not found; no summary (the per-run results are in $RES)"
    echo "== done: $OUT"
    exit 0
fi
python3 -I - "$RES" "$DIRS" "$MODE" > "$OUT/summary.txt" <<'EOF'
import sys, statistics as st
from collections import defaultdict
dirs, mode = sys.argv[2].split(), sys.argv[3]
lines = [l.split() for l in open(sys.argv[1])]
def kv(f): return dict(x.split('=', 1) for x in f if '=' in x)
if mode == 'selfloop':
    runs = defaultdict(lambda: defaultdict(list))       # (dir, jitter, n) -> run -> [writer dicts]
    tot = defaultdict(list)
    for f in lines:
        d = kv(f); key = (d['label'], int(d.get('jitter', 0)), int(d['n']))
        if f[1] == 'TOTAL': tot[key].append(float(d['tput']))
        else: runs[key][d['run']].append(d)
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
elif mode == 'append':
    tot = defaultdict(list)                             # (dir, n) -> [TOTAL dict per run]
    byrun = defaultdict(lambda: defaultdict(list))      # (dir, n) -> run -> [writer tput]
    for f in lines:
        d = kv(f)
        if f[1] == 'TOTAL': tot[(d['label'], int(d['n']))].append(d)
        elif f[1] == 'ARESULT': byrun[(d['label'], int(d['n']))][d['run']].append(float(d['tput']))
    print('%-4s %2s %4s %12s %10s %15s %14s' % ('dir', 'n', 'runs', 'Mmsg/s all', 'MB/s all', 'Mmsg/s/writer', 'all min..max'))
    for key in sorted(tot):
        t = [float(d['tput']) for d in tot[key]]
        m = [float(d['mbps']) for d in tot[key]]
        pw = [st.mean(v) for v in byrun[key].values()]
        print('%-4s %2d %4d %12.3f %10.1f %15.3f %6.2f..%-6.2f' % (key[0], key[1], len(t), st.median(t) / 1e6,
              st.median(m), st.median(pw) / 1e6 if pw else 0.0, min(t) / 1e6, max(t) / 1e6))
    print('\nDirectories: ' + '  '.join('d%d=%s' % (i + 1, d) for i, d in enumerate(dirs)))
    print('Medians across repeats. all = every writer\'s measured messages / (last end - first start);')
    print('per writer = its messages / its own span. Every run was read back in full as a new queue')
    print('instance: indices contiguous, each writer\'s sequence complete and in order, payload bytes.')
else:
    rows = defaultdict(list)                            # (dir, profile, n, who) -> [dict per run]
    for f in lines:
        if f[1] != 'RRESULT': continue
        d = kv(f)
        if d['who'] != 'all' and not d['who'].startswith('step'): continue
        rows[(d['label'], d['profile'], int(d['n']), d['who'])].append(d)
    cols = ['req_rate', 'ach_rate', 'lat_p50', 'lat_p99', 'lat_p999', 'lat_p9999', 'lat_max', 'lag_p99', 'late']
    order = lambda w: -1 if w == 'all' else int(w[4:])
    last = None
    for key in sorted(rows, key=lambda k: (k[1], k[2], k[0], order(k[3]))):
        if (key[1], key[2], key[0]) != last:
            last = (key[1], key[2], key[0])
            print('\n%s  n=%d  %s  (%d runs)' % (key[1], key[2], key[0], len(rows[key])))
            print('%-7s ' % 'who' + ' '.join('%10s' % c for c in cols))
        med = {c: st.median(float(r[c]) for r in rows[key]) for c in cols}
        print('%-7s ' % key[3] + ' '.join('%10.0f' % med[c] for c in cols))
    print('\nDirectories: ' + '  '.join('d%d=%s' % (i + 1, d) for i, d in enumerate(dirs)))
    print('Medians across repeats. Rates in messages/s over all producers (req = requested,')
    print('ach = achieved send rate); latency (lat_*) = consumer receipt - scheduled send time, ns;')
    print('lag_p99 = 99th percentile of actual - scheduled send time, ns; late = messages sent more')
    print('than 1 us after their scheduled time. A lag that grows with the rate means the producers')
    print('could not keep to the schedule: the latency then includes the backlog, as it should.')
EOF
cat "$OUT/summary.txt"
echo "== done: $OUT (results.txt, summary.txt, env.txt, runs/)"
