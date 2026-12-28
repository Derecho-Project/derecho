#!/usr/bin/env bash
# Runs RDMC's own source on a simulated network and compares each event with the Lean model.
#   compare.sh BUILD_DIRECTORY     a directory in which Derecho was configured with CMake
# CXX names the compiler. EXTRA_FLAGS can add directories to search.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
build=${1:?name a build directory of Derecho}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
(cd "$here/.." && lake build trace)
# shellcheck disable=SC2086
"${CXX:-g++}" -std=c++20 -O1 -DNDEBUG -I"$root/include" -I"$build/include" ${EXTRA_FLAGS:-} \
    "$here/trace.cpp" "$root/src/rdmc/schedule.cpp" "$root/src/rdmc/group_send.cpp" -lfmt -o "$work/trace"
for run in "schedules 40 12" "runs 17 4 40" "runs 33 3 4"; do
    "$work/trace" $run > "$work/code"
    "$here/../.lake/build/bin/trace" $run > "$work/model"
    if ! cmp -s "$work/code" "$work/model"; then
        echo "$run: the code (<) and the model (>) differ" >&2
        diff "$work/code" "$work/model" | head -n 6 >&2 || true
        exit 1
    fi
    echo "$run: the code and the model agree on $(wc -l < "$work/code") lines"
done
