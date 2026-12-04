#!/usr/bin/env bash
# Run inside an isolated container with a fresh POLYPHENY_HOME and mounted benchmark inputs.
set -euo pipefail
java -Xms256m -Xmx2g -Djava.awt.headless=true -jar /inputs/server.jar -mode TEST -daemon -memoryCatalog -noAutoDocker -defaultStore hsqldb > /results/server.log 2>&1 &
server=$!
trap 'kill "$server" 2>/dev/null || true' EXIT
for ((i=0;i<120;i++)); do
    if grep -Fq 'ready to process your queries' /results/server.log; then break; fi
    if ! kill -0 "$server" 2>/dev/null; then tail -40 /results/server.log >&2; exit 1; fi
    sleep 1
done
grep -Fq 'ready to process your queries' /results/server.log
java -Xmx768m -Dtpcc.items="${TPCC_ITEMS:-100000}" -Dtpcc.customers="${TPCC_CUSTOMERS:-3000}" \
    -Dtpcc.districts="${TPCC_DISTRICTS:-10}" -cp '/inputs/classes:/inputs/jdbc.jar:/inputs/oltp/*' \
    com.oltpbenchmark.api.TpccJdbc "${TPCC_WARMUPS:-1}" "${TPCC_SAMPLES:-3}" "${TPCC_MODE:-full}" \
    > /results/client.csv 2> /results/client.log || { tail -60 /results/client.log >&2; exit 1; }
