#!/usr/bin/env bash
# wrapper_ref.sh REPO — print the branch of mmapq-rs or mmapq-py that goes with the mmapq commit under test.
#
# Pull request: the head branch, else the base branch, else main. Anything else: the branch of the same name, else main.
#
# A batch is pushed as three ci-check/** branches, mmapq first (each wrapper's
# own CI needs the new c/ commit to exist). The run for mmapq starts at that
# push, so a wrapper branch may not exist yet, or may still hold an earlier
# round's gitlink. For a push to ci-check/** this waits (every 15 s, at most
# 5 min) until the wrapper's branch exists and its c gitlink is the commit
# under test. At the deadline it goes on with what is there and says so: a
# branch of mmapq alone is allowed.
#
# A lookup that fails is not "no such branch". It is tried three times and then
# fails the job; falling back to main would test the wrong wrapper.
#
# Reads EVENT, REF_NAME, HEAD_REF, BASE_REF, SHA. For its test only: WRAPPER_BASE, WAIT_STEP, WAIT_MAX (seconds).
set -euo pipefail
repo=${1:?usage: wrapper_ref.sh REPO}
url=${WRAPPER_BASE:-https://github.com/algoteq-labs}/$repo.git

gitlink() {   # gitlink BRANCH -> the c gitlink of that branch's tip, or nothing
    local d; d=$(mktemp -d)
    git -C "$d" init -q
    if git -C "$d" fetch -q --depth=1 "$url" "refs/heads/$1" 2>/dev/null; then
        git -C "$d" ls-tree FETCH_HEAD c | awk '{print $3}'
    fi
    rm -rf -- "${d:?}"
}

exists() {    # exists BRANCH -> 0 or 1; ends the script if GitHub cannot say
    local rc try
    for try in 1 2 3; do
        rc=0; git ls-remote --exit-code "$url" "refs/heads/$1" > /dev/null 2>&1 || rc=$?
        case $rc in 0) return 0;; 2) return 1;; esac      # 2: git's code for "no such ref"
        [ "$try" = 3 ] || sleep "${WAIT_STEP:-15}"
    done
    echo "::error::$repo: looking up branch $1 failed (git ls-remote exit $rc)" >&2
    exit 1
}

if [ "$EVENT" = push ] && [[ "$REF_NAME" == ci-check/* ]]; then
    deadline=$(( $(date +%s) + ${WAIT_MAX:-300} ))
    while :; do
        gl=$(gitlink "$REF_NAME")
        if [ "$gl" = "$SHA" ]; then echo "$repo $REF_NAME: c gitlink = $SHA" >&2; echo "$REF_NAME"; exit 0; fi
        if [ "$(date +%s)" -ge "$deadline" ]; then
            echo "::warning::$repo $REF_NAME: c gitlink is '${gl:-<no such branch>}', not $SHA, after ${WAIT_MAX:-300} s; going on with what is there" >&2
            break
        fi
        sleep "${WAIT_STEP:-15}"
    done
fi
if [ "$EVENT" = pull_request ]; then cand=("${HEAD_REF:-}" "${BASE_REF:-}"); else cand=("$REF_NAME"); fi
for r in "${cand[@]}"; do
    if [ -n "$r" ] && exists "$r"; then echo "$r"; exit 0; fi
done
echo main
