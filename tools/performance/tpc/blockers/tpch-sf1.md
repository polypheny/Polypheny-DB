# TPC-H Q5 bei Skalierungsfaktor 1

Der Endstand lieferte auf zwei frisch geladenen Servern sechsmal die erwarteten fünf Länder und ihre Umsätze. Der Median betrug **3,325 s beim ersten Aufruf** und **3,094 s bei Wiederholung**. Auf drei der vier Basisserver erreichte Q5 das 90-s-Limit, auf dem vierten lieferte dieselbe Distribution die Referenz in 3,692 s. Ein allgemeiner Beschleunigungsfaktor lässt sich aus dieser Streuung nicht ableiten. [Alle Einzelmessungen und Abbrüche](results/tpch-sf1-samples.csv)

## Bestätigung am Endstand

Der erste Basisserver lieferte das Ergebnis in 3,692 s, der zweite erreichte das 90-s-Limit. Für den Median der Basis fehlt damit die vollständige Laufzeit des zweiten Servers. Im vollständig gemessenen ersten Paar sank die Zeit auf dem Endstand um 9,2 % beim Erstaufruf und um 16,1 % beim Median der Wiederholungen. Jede Zeile fasst eine frisch gestartete Instanz der angegebenen Revision zusammen. Die Reihenfolge wurde zwischen den Paaren umgekehrt. [Server, Revisionen und Prüfsummen](results/tpch-sf1-series.json)

| Paar | Build in Ausführungsreihenfolge | Erster Aufruf | Zweiter Aufruf | Dritter Aufruf |
|---:|---|---:|---:|---:|
| 1 | Basis `6f2851973` | 3,692 s | 3,539 s | 3,824 s |
| 1 | Endstand `60f8b5e47` | 3,351 s | 3,102 s | 3,079 s |
| 2 | Endstand `60f8b5e47` | 3,298 s | 3,112 s | 3,084 s |
| 2 | Basis `6f2851973` | 90-s-Limit | entfallen | entfallen |

Q5 berechnet den Umsatz nach Land für Bestellungen aus dem Jahr 1994 und die Region Asien. Der Client prüfte für jeden abgeschlossenen Lauf die fünf Zeilen in Ergebnisreihenfolge gegen DuckDB 1.3.2, einschließlich der Umsätze. Die Referenzreihenfolge lautet Indonesien, Vietnam, China, Indien und Japan. [Referenz und Prüfsummen des Datensatzes](../results/tpch-sf1-fixture.json)

## Vorserie zum Zwischenstand

Die zwei Basisserver brachen ihren ersten Aufruf nach jeweils 90 s ab. Der Zwischenstand mit den drei ersten Optimierungen erreichte auf beiden Servern die Referenz. Seine vorläufigen Mediane betrugen 3,367 s beim ersten Aufruf und 3,145 s bei Wiederholung. Jeder Timeout markiert einen tatsächlich gestarteten Aufruf. Die jeweils zwei folgenden Wiederholungen entfielen. [Einzelmessungen](results/tpch-sf1-samples.csv)

| Paar | Build in Ausführungsreihenfolge | Erster Aufruf | Zweiter Aufruf | Dritter Aufruf |
|---:|---|---:|---:|---:|
| 1 | Basis `6f2851973` | 90-s-Limit | entfallen | entfallen |
| 1 | Zwischenstand `54b886b5b` | 3,381 s | 3,244 s | 3,179 s |
| 2 | Zwischenstand `54b886b5b` | 3,354 s | 3,118 s | 3,037 s |
| 2 | Basis `6f2851973` | 90-s-Limit | entfallen | entfallen |

## Join-Reihenfolge und Planstatistiken

Q5 verbindet sechs Tabellen. Die Änderung an der MultiJoin-Regel bevorzugt Gleichheiten, bei denen eine Spalte den vollständigen einspaltigen Primärschlüssel einer Basistabelle bildet. In dem bei SF 0,01 aufgezeichneten Basisplan verband HSQLDB Lieferanten und Kunden desselben Landes, bevor die zugehörigen Bestellungen feststanden. Im optimierten Plan verbindet HSQLDB die auf Asien beschränkten Lieferanten zunächst mit ihren Auftragspositionen, dann mit den Bestellungen von 1994 und zuletzt mit den zugehörigen Kunden. Beide Pläne führen die vollständige Abfrage im HSQLDB-Store aus. [Plantexte und SQL](results/tpch-plan-controls.txt)

Der isolierte Pilot ersetzte allein die Join-Gewichtung auf der Basisdistribution. Q5 lieferte auf einem frischen SF-1-Server nach **3,376 s** und bei Wiederholung nach **3,156 s** die fünf Referenzzeilen. Auf einem separaten langsamen Basisserver arbeitete HSQLDB nach acht und 16 Sekunden am AVL-Index eines materialisierten Zwischenergebnisses. Die Stichprobe nach 24 Sekunden zeigte eine Indexsuche. Die langsamen SF-1-Zeitläufe selbst zeichneten keinen vollständigen Plan auf. [Pilot und Einzelmessungen](results/tpch-sf1-samples.csv) · [Drei Thread-Stichproben](results/q5-stacks.csv)

Auf einem weiteren frisch geladenen SF-1-Server wählte bereits die Basis den schnellen Join über die Auftragspositionen. Der physische Plan und der SQL-Text dieses Laufs stimmen per SHA-256 mit dem Zwischenstand bei SF 0,01 überein. Q5 benötigte 3,550 s auf diesem Basisserver und 3,310 s beim separaten Diagnoselauf des Endstands. Beide SF-1-Diagnosen erzeugten bytegleiche physische Polypheny-Pläne und SQL-Texte für HSQLDB. Die Zeitmediane oben beruhen auf den Läufen ohne Planaufzeichnung. [Basisplan und SQL](results/tpch-sf1-q5-baseline-plan.txt) · [Plan- und SQL-Prüfsummen beider SF-1-Diagnosen](results/tpch-sf1-q5-plan-statistics.csv)

| Tabelle | Verifizierte Zeilen | Monitoring bei der SQL-Erzeugung · Basis | Monitoring bei der SQL-Erzeugung · Endstand |
|---|---:|---:|---:|
| LINEITEM | 6.001.215 | 5.337.919 | 6.001.215 |
| ORDERS | 1.500.000 | 279.648 | 1.500.000 |
| CUSTOMER | 150.000 | 150.000 | 150.000 |
| SUPPLIER | 10.000 | 10.000 | 10.000 |
| NATION | 25 | 25 | 25 |
| REGION | 5 | 5 | 5 |

Auf dem Endstand entsprachen die überwachten Zeilenzahlen aller sechs Tabellen bei der SQL-Erzeugung dem geprüften Tabelleninhalt. Der Endstand aktualisiert die Zeilen- und Aufrufzähler je Tabelle atomar. [Isolierte Gegenprobe für das Monitoring](statistics.md)

Die Monitoring-Werte für LINEITEM und ORDERS lagen beim schnellen Basisplan unter den geprüften Tabellenkardinalitäten. Die Momentaufnahme liefert damit ein Beispiel für unterschiedliche Statistiken nach identischem Laden. Für die drei abgebrochenen Basisläufe fehlen Aufzeichnungen der beim Planen vorliegenden Zeilenschätzungen. [Statistiken bei der Planerzeugung](results/tpch-sf1-q5-plan-statistics.csv)

## Gegenprobe mit Q7, Q8 und Q9

Zwei weitere Serverpaare führten Q7, Q8 und Q9 je einmal in dieser Reihenfolge auf derselben Instanz aus. Die vier Server gehörten zum Vergleich von Basis und Zwischenstand. In Paar 1 startete die Basis zuerst, in Paar 2 der Zwischenstand. Alle zwölf Ergebnisse bestanden den zellenweisen Vergleich mit DuckDB. [Einzelmessungen](results/tpch-sf1-samples.csv)

| Abfrage | Paar 1 · Basis | Paar 1 · Zwischenstand | Paar 2 · Basis | Paar 2 · Zwischenstand |
|---|---:|---:|---:|---:|
| Q7 · Handel zwischen Ländern | 4,227 s | 5,086 s | 3,596 s | 7,796 s |
| Q8 · Marktanteil eines Landes | 3,126 s | 2,957 s | 2,895 s | 3,859 s |
| Q9 · Gewinn nach Produkt | 7,825 s | 8,475 s | 27,281 s | 9,337 s |

Q7 dauerte auf dem Zwischenstand in beiden Paaren länger. Bei Q8 und Q9 wechselte die Richtung. Besonders stark streute Q9 auf der Basis mit 7,825 und 27,281 s. Eine Plankontrolle bei SF 0,01 ergab für Q7, Q8 und Q9 je identische physische Polypheny-Pläne und SQL-Texte für HSQLDB. Für Q5 unterschieden sich beide. [Prüfsummen der Pläne und SQL-Texte](results/tpch-plan-controls.csv)

### Kontrollpaar am Endstand

Nach Abschluss des 22-Abfragen-Vergleichs bei SF 0,01 lief die gleiche Folge Q7, Q8, Q9 auf zwei weiteren frisch geladenen SF-1-Servern. Zuerst lief die Basis, anschließend der vollständige Endstand mit den atomaren Statistikzählern. Die Laufzeitänderung bezieht sich jeweils auf dieses eine Paar. [Einzelmessungen und Reihenfolge](results/tpch-sf1-samples.csv)

| Abfrage | Basis | Endstand | Laufzeitänderung |
|---|---:|---:|---:|
| Q7 | 4,903 s | 4,771 s | −2,7 % |
| Q8 | 3,082 s | 3,175 s | +3,0 % |
| Q9 | 17,895 s | 8,698 s | −51,4 % |

Alle sechs Ausführungen lieferten die geprüften vier Zeilen für Q7, zwei für Q8 und 175 für Q9. Q7 war in diesem Paar 2,7 % schneller, nachdem es auf dem Zwischenstand in beiden Paaren länger gedauert hatte. Bei Q8 stieg die Laufzeit um 3,0 %. Q9 dauerte auf dem Endstand rund halb so lange, wobei schon die drei Q9-Basiszeiten von 7,825 bis 27,281 s reichten. Das zusätzliche Paar misst die Gesamtwirkung aller Änderungen in einer Startreihenfolge. Für eine belastbare Zuordnung der Unterschiede zu einzelnen Änderungen wären weitere unabhängige Paare nötig.

## Messbedingungen und Reproduktion

Jeder Server startete in einer eigenen JVM unter Linux/arm64 mit leerem HSQLDB-Memory-Store und maximal 24 GiB Heap. DBGEN erzeugte 8.661.245 Zeilen, darunter 6.001.215 Auftragspositionen und 1.500.000 Bestellungen. Der JDBC-Loader prüfte alle acht Tabellen mit `COUNT(*)`. Die erste Q5-Ausführung begann danach, ohne Aufwärmlauf. Die Messung begann vor dem Anlegen des JDBC-Statements und endete nach dem Auslesen der Ergebnisse und dem Commit. Der Zellenvergleich mit DuckDB 1.3.2 folgte anschließend. [Eingabe- und Referenzprüfsummen](../results/tpch-sf1-fixture.json) · [Messclient und Vergleichstoleranzen](../TpchJdbc.java)

Bei erfolgreichem Erstaufruf führte derselbe Client Q5 zweimal auf derselben Instanz erneut aus. Nach einer Fristüberschreitung brach der Client den Serverlauf ab. Für den Median der Erstaufrufe zählt jeder der zwei Server einmal. Für die Wiederholungen wird zuerst pro Server der Median seiner zwei Werte berechnet, anschließend über beide Server-Mediane. [Status, Zeiten und JAR-Prüfsummen](results/tpch-sf1-series.json)

Datensatz und Client lassen sich mit der SF-1-Anleitung erzeugen. Das folgende Beispiel vergleicht zwei Serverpaare mit entgegengesetzter Startreihenfolge. `BEFORE_JAR` bezeichnet den Basis-Build, `AFTER_JAR` für die Bestätigungsserie den Endstand aus dem Manifest. Für die Vorserie wird stattdessen der Zwischenstand verwendet. Die Laufverzeichnisse jeder Serie müssen getrennt sein. [Build und Testdaten](../tpch-sf1.md)

```sh
python3 tools/performance/tpc/tpch_compare.py "$BEFORE_JAR" "$AFTER_JAR" \
    "$work/jdbc.jar" "$work/sf1-classes" "$work/sf1" "$work/sf1-q5-comparison" \
    --image "$image" --server-heap-gib 24 --cases 5 --budget 90 --pairs 2 --warmups 0 --samples 3
python3 tools/performance/tpc/tpch_collect.py "$work/sf1-q5-comparison" "$work/sf1-q5-summary.csv"
```

Für die Gegenprobe bezeichnet `INTERIM_JAR` die Distribution des Zwischenstands. Der Container-Runner lädt den Store einmal pro Server und übergibt die Folge `7,8,9` an dieselbe JDBC-Verbindung. Jede Kontrollabfrage läuft einmal. [Container-Runner](../tpch_container.sh)

```sh
sf1_control() {
    mkdir "$work/$1"
    docker run --rm --network none \
        -e POLYPHENY_HOME=/tmp/home -e TPCH_SERVER_HEAP=24g \
        -e TPCH_BUDGET_SECONDS=90 -e TPCH_PROFILE=comparison \
        -v "$2:/inputs/server.jar:ro" -v "$work/jdbc.jar:/inputs/jdbc.jar:ro" \
        -v "$work/sf1-classes:/inputs/classes:ro" -v "$work/sf1:/fixture:ro" \
        -v "$PWD/tools/performance/tpc/tpch_container.sh:/tpch.sh:ro" \
        -v "$work/$1:/results" "$image" bash /tpch.sh 0 1 7,8,9
}
sf1_control controls-1-basis "$BEFORE_JAR"
sf1_control controls-1-zwischenstand "$INTERIM_JAR"
sf1_control controls-2-zwischenstand "$INTERIM_JAR"
sf1_control controls-2-basis "$BEFORE_JAR"
sf1_control endkontrolle-basis "$BEFORE_JAR"
sf1_control endkontrolle-endstand "$AFTER_JAR"
```
