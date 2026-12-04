# TPC-H bei Skalierungsfaktor 1

Q19 lieferte auf dem Kandidaten nach **6,913 s** die von DuckDB erwartete Summe von 3.083.843,0578. Auf der Basis erreichte dieselbe Abfrage die Frist von 90 s. Q1 und Q6 lieferten auf beiden Ständen jeweils drei geprüfte Ergebnisse. Q5 erreichte auf beiden Ständen bei der ersten Ausführung das 90-s-Limit. [Einzelmessungen und Status](results/tpch-sf1-samples.csv)

| Abfrage | Ausführung | Basis in ms | Kandidat in ms | Laufzeitänderung |
|---|---|---:|---:|---:|
| Q1 | erste Ausführung | 2.423,91 | 2.204,75 | −9,04 % |
| Q1 | Median zweier Wiederholungen | 2.129,34 | 2.082,84 | −2,18 % |
| Q6 | erste Ausführung | 922,14 | 834,81 | −9,47 % |
| Q6 | Median zweier Wiederholungen | 785,17 | 765,55 | −2,50 % |
| Q5 | erste Ausführung | 90-s-Limit | 90-s-Limit | – |
| Q19 | erste Ausführung | 90-s-Limit | 6.912,67 | – |

Die vier ausgelassenen Q5-Wiederholungen sind in den Rohdaten als `not-run` markiert. Jeder Timeout steht ausschließlich für die tatsächlich begonnene Abfrage. [SF1-Referenz und Datenprüfsummen](results/tpch-sf1-fixture.json)

## Daten und Methode

DBGEN erzeugte mit Skalierungsfaktor 1 insgesamt 8.661.245 Zeilen. Davon entfielen 6.001.215 auf LINEITEM, 1.500.000 auf ORDERS und 800.000 auf PARTSUPP. Jede Variante lief auf einem eigenen frischen HSQLDB-Memory-Store. Der Loader legte dasselbe Schema mit den dokumentierten Primärschlüsseln an, schrieb die DBGEN-Daten über Prism in 256er-Batches und prüfte anschließend alle acht Tabellen mit `COUNT(*)`. Ein erster Versuch auf der Basis mit 12 GiB endete während des LINEITEM-Ladens mit `OutOfMemoryError`. Die Vergleichsläufe verwendeten je 24 GiB maximalen Server-Heap auf derselben Docker-VM (Linux/arm64, 16 CPUs, 31,29 GiB Arbeitsspeicher). Ladezeit und Verifikation sind von der SQL-Zeit ausgenommen. [Datengenerator, SQL und Ergebnisvergleich](tpch.md)

Die ersten beiden Server führen Q1 und Q6 abwechselnd je dreimal und anschließend Q5 bis zu dreimal auf derselben Verbindung aus. Für Q19 wurde pro Variante ein weiterer Server frisch geladen. Q19 war auf diesen beiden Servern die erste analytische Abfrage. Die Tabellenprüfungen waren bereits abgeschlossen. „Kalt“ bezeichnet die erste Ausführung dieser Abfrage auf dem bereits geladenen Server, „warm“ die weiteren Ausführungen. Für die Q1/Q6/Q5-Serie war die Reihenfolge Basis und dann Kandidat, für die beiden gesonderten Q19-Läufe Kandidat und dann Basis. Jeder abgeschlossene Aufruf enthält das Anlegen des JDBC-Statements, Senden der SQL, das Lesen und Schließen der Ergebnisse sowie den Commit. Nach der Zeitmessung vergleicht der Client sämtliche Ergebniszellen mit den von DuckDB 1.3.2 berechneten Werten. Wie im kleineren Vergleich verwendet Q1 im separat geprüften Polypheny-Dialekt explizite DECIMAL-Casts für die AVG-Eingaben. Q5, Q6 und Q19 verwenden die ursprünglichen QGEN-Abfragen. Beim Ablauf der Frist von 90 Sekunden beendet der Client die Serie. Jede Kombination aus Abfrage und Stand beruht auf einer Serverinstanz. [JDBC-Client](TpchJdbc.java) · [Prüfsummen und Lademengen](results/tpch-sf1-series.json)

## Reproduktion

Die Befehle setzen das in der TPC-H-Anleitung erzeugte Kit, das Python-Environment mit DuckDB 1.3.2, den JDBC-Treiber 3.1 und das Linux/arm64-JDK-Image voraus. `BEFORE_JAR` ist die Distribution des Commits `427f3d898fa86c52c84420a97825afcbe2a55a1b`, `AFTER_JAR` die von `6f2851973a6b228f9628aac51f999ab21dcb7acf`. Das temporäre Arbeitsverzeichnis `work` und die JAR-Pfade müssen absolut sein. [Build und TPC-H-Vorbereitung](tpch.md)

```sh
"$work/venv/bin/python" tools/performance/tpc/tpch_prepare.py "$kit" "$work/sf1" --scale 1
mkdir "$work/sf1-classes"
"$JAVA_HOME/bin/javac" -d "$work/sf1-classes" tools/performance/tpc/TpchJdbc.java
```

Der Messclient gab zusätzlich alle 262.144 bestätigten Zeilen einen Ladefortschritt aus. SQL, Batchgröße, Commitgrenzen und Messcode entsprechen der hier übersetzten Version.

```sh
cat > "$work/sf1-server.sh" <<'SH'
#!/bin/bash
set -euo pipefail
java -Xms256m -Xmx24g -XX:+ExitOnOutOfMemoryError -Djava.awt.headless=true \
    -jar /inputs/server.jar -mode TEST -daemon -memoryCatalog -noAutoDocker -defaultStore hsqldb > /results/server.log 2>&1 &
server=$!
trap 'kill -KILL "$server" 2>/dev/null || true' EXIT
until grep -Fq 'ready to process your queries' /results/server.log; do kill -0 "$server"; sleep 1; done
client=(java -Xmx384m -cp /inputs/classes:/inputs/jdbc.jar TpchJdbc /fixture)
"${client[@]}" load > /results/load.log 2>&1
if [[ $1 == *-q19 ]]; then
    "${client[@]}" run 0 1 19 > /results/q19-samples.csv 2> /results/q19-client.log
else
    "${client[@]}" run 0 1 1,6,1,6,1,6,5,5,5 > /results/samples.csv 2> /results/client.log
fi
SH

sf1_run() {
    mkdir "$work/sf1-$1"
    docker run --rm --network none \
        -e POLYPHENY_HOME=/tmp/home -e TPCH_PROFILE=comparison -e TPCH_BUDGET_SECONDS=90 \
        -v "$2:/inputs/server.jar:ro" -v "$work/jdbc.jar:/inputs/jdbc.jar:ro" \
        -v "$work/sf1-classes:/inputs/classes:ro" -v "$work/sf1:/fixture:ro" \
        -v "$work/sf1-server.sh:/tpch.sh:ro" -v "$work/sf1-$1:/results" \
        "$image" bash /tpch.sh "$1"
}
sf1_run before "$BEFORE_JAR" || test "$?" -eq 124
sf1_run after "$AFTER_JAR" || test "$?" -eq 124
sf1_run after-q19 "$AFTER_JAR" || test "$?" -eq 124
sf1_run before-q19 "$BEFORE_JAR" || test "$?" -eq 124
```
