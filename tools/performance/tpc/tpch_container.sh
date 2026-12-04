#!/bin/bash
# Mount the DBMS ("server.jar"), JDBC driver ("jdbc.jar"), client classes directory,
# prepared fixture directory and writable results at the paths used below.
set -euo pipefail
cd /tmp
java -Xms256m "-Xmx${TPCH_SERVER_HEAP:-2g}" -Djava.awt.headless=true -jar /inputs/server.jar -mode TEST -daemon -memoryCatalog -noAutoDocker -defaultStore hsqldb > /results/server.log 2>&1 &
server=$!
trap 'kill -KILL "$server" 2>/dev/null || true' EXIT
for ((i=0;i<100;i++)); do
    if grep -Fq 'ready to process your queries' /results/server.log; then break; fi
    if ! kill -0 "$server" 2>/dev/null; then tail -30 /results/server.log; exit 1; fi
    sleep 1
done
grep -Fq 'ready to process your queries' /results/server.log
client=(java -Xmx384m -cp /inputs/classes:/inputs/jdbc.jar TpchJdbc /fixture)
"${client[@]}" load > /results/load.log 2>&1
set +e
# The client enforces the deadline separately for each query. The outer bound also
# terminates a stuck client JVM, for instance during initialization.
case_count=22
if [[ -n ${3:-} ]]; then
    IFS=, read -ra queries <<< "$3"
    case_count=${#queries[@]}
fi
outer_budget=$(( case_count * ( ${1:-0} + ${2:-1} ) * (${TPCH_BUDGET_SECONDS:-1800} + 5) + 10 ))
timeout --kill-after=2 "$outer_budget" "${client[@]}" run "$@" > /results/samples.csv 2> /results/client.log
status=$?
set -e
echo "$status" > /results/status
exit "$status"
