#!/usr/bin/env bash
# Repeats the benchmark from README.md: GoThink from this directory, an older GoThink release and the official
# python driver (rethinkdb-dump and rethinkdb-restore), on DOCUMENTS documents in two tables with secondary indexes.
# Every export reads the same server and every import goes to a new, empty server. Prints the median of RUNS runs.
#
# Needs: Linux, rethinkdb, go, git, python3 with the rethinkdb package (pip install rethinkdb).
# Settings: RUNS (default 3), DOCUMENTS (default 1000000), OLD_VERSION (git tag, default v1.0.5), PORT (default 28100).
set -euo pipefail
shopt -s inherit_errexit

RUNS=${RUNS:-3}
DOCUMENTS=${DOCUMENTS:-1000000}
OLD_VERSION=${OLD_VERSION:-v1.0.5}
PORT=${PORT:-28100}
SOURCE_PORT=$PORT
TARGET_PORT=$((PORT + 10))
REPO=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d "${TMPDIR:-/tmp}/gothink.benchmark.XXXXXX")
PIDS=()

cleanup() {
	for pid in "${PIDS[@]}"; do
		kill "$pid" 2>/dev/null || true
		wait "$pid" 2>/dev/null || true
	done
	rm -rf "$WORK"
}
trap cleanup EXIT

for tool in rethinkdb go git python3 rethinkdb-dump rethinkdb-restore; do
	command -v "$tool" >/dev/null || { echo "$tool not found" >&2; exit 1; }
done

echo "Building GoThink from this directory and $OLD_VERSION with $(go version)..."
(cd "$REPO" && go build -o "$WORK/gothink-new" ./cmd/gothink)
mkdir "$WORK/old-src"
git -C "$REPO" archive "$OLD_VERSION" | tar -x -C "$WORK/old-src"
(cd "$WORK/old-src" && go build -o "$WORK/gothink-old" ./cmd/gothink)

# start_server DIRECTORY PORT starts RethinkDB and waits until it accepts connections.
start_server() {
	rethinkdb --directory "$1" --driver-port "$2" --cluster-port $(($2 + 1)) --no-http-admin --bind 127.0.0.1 \
		>"$1.log" 2>&1 &
	SERVER_PID=$!
	PIDS+=("$SERVER_PID")
	for _ in $(seq 1 60); do
		if python3 -c 'import sys; from rethinkdb import r; r.connect(port=int(sys.argv[1])).close()' "$2" 2>/dev/null; then
			return
		fi
		sleep 1
	done
	echo "RethinkDB did not start, see $1.log" >&2
	exit 1
}

stop_server() {
	kill "$1"
	wait "$1" 2>/dev/null || true
}

echo "Filling the source server with $DOCUMENTS documents..."
start_server "$WORK/source" "$SOURCE_PORT"
python3 - "$SOURCE_PORT" "$DOCUMENTS" <<'PYTHON'
import sys
from rethinkdb import r

port, documents = int(sys.argv[1]), int(sys.argv[2])
connection = r.connect(port=port)
r.db_create("bench").run(connection)
half = documents // 2
for name in ("users", "events"):
    r.db("bench").table_create(name).run(connection)
    table = r.db("bench").table(name)
    table.index_create("group").run(connection)
    table.index_create("score").run(connection)
    table.index_wait().run(connection)
    for start in range(0, half, 50000):
        table.insert(r.range(start, min(start + 50000, half)).map(lambda i: {
            "id": i,
            "group": i.mod(100),
            "score": i.mul(7).mod(1000),
            "name": r.expr("name-").add(i.coerce_to("string")),
            "tags": ["a", "b", i.mod(10).coerce_to("string")],
        })).run(connection, durability="soft")
PYTHON

# measure prints the time of the command in seconds.
measure() {
	local start end
	start=$(date +%s.%N)
	if ! "$@" >"$WORK/command.log" 2>&1 </dev/null; then
		echo "Failed: $*" >&2
		cat "$WORK/command.log" >&2
		return 1
	fi
	end=$(date +%s.%N)
	awk -v start="$start" -v end="$end" 'BEGIN { printf "%.2f", end - start }'
}

median() {
	sort -n | awk '{ values[NR] = $1 } END { printf "%.1f", (NR % 2) ? values[(NR + 1) / 2] : (values[NR / 2] + values[NR / 2 + 1]) / 2 }'
}

declare -A EXPORT IMPORT SIZE
for name in new old python; do
	exports=() imports=()
	for run in $(seq 1 "$RUNS"); do
		backup="$WORK/$name.tar.gz"
		rm -f "$backup"
		case $name in
		python) seconds=$(measure rethinkdb-dump -c "localhost:$SOURCE_PORT" -f "$backup") ;;
		*) seconds=$(measure "$WORK/gothink-$name" export --port "$SOURCE_PORT" --output "$backup") ;;
		esac
		exports+=("$seconds")
		SIZE[$name]=$(stat -c %s "$backup")

		rm -rf "$WORK/target"
		start_server "$WORK/target" "$TARGET_PORT"
		case $name in
		python) seconds=$(measure rethinkdb-restore -c "localhost:$TARGET_PORT" "$backup") ;;
		*) seconds=$(measure "$WORK/gothink-$name" import --port "$TARGET_PORT" --file "$backup") ;;
		esac
		imports+=("$seconds")
		count=$(python3 -c 'import sys; from rethinkdb import r; c = r.connect(port=int(sys.argv[1])); print(sum(r.db("bench").table(t).count().run(c) for t in ("users", "events")))' "$TARGET_PORT")
		stop_server "$SERVER_PID"
		if [ "$count" -ne "$((DOCUMENTS / 2 * 2))" ]; then
			echo "$name restored $count documents instead of $((DOCUMENTS / 2 * 2))" >&2
			exit 1
		fi
		echo "$name, run $run: export ${exports[-1]} s, import ${imports[-1]} s"
	done
	EXPORT[$name]=$(printf '%s\n' "${exports[@]}" | median)
	IMPORT[$name]=$(printf '%s\n' "${imports[@]}" | median)
done

echo
printf '%-12s %14s %14s %14s\n' "" "GoThink (new)" "GoThink $OLD_VERSION" "Python driver"
printf '%-12s %12s s %12s s %12s s\n' Export "${EXPORT[new]}" "${EXPORT[old]}" "${EXPORT[python]}"
printf '%-12s %12s s %12s s %12s s\n' Import "${IMPORT[new]}" "${IMPORT[old]}" "${IMPORT[python]}"
awk -v new="${SIZE[new]}" -v old="${SIZE[old]}" -v python="${SIZE[python]}" \
	'BEGIN { printf "%-12s %11.1f MB %11.1f MB %11.1f MB\n", "Backup size", new / 1e6, old / 1e6, python / 1e6 }'
