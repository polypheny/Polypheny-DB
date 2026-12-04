# TPC-C mit einem Warehouse und fünf Transaktionstypen

## Abschlussmessung mit vier Serverpaaren

Der Durchsatz stieg von **144,40 auf 156,28 Commits/s (+8,22 %)**. In allen vier Vergleichen verarbeitete der Kandidat mehr Transaktionen pro Sekunde, mit Zuwächsen zwischen 5,15 und 10,71 %. Jeder Stand verarbeitete insgesamt 4.000 gewertete Transaktionsversuche. Die acht Server liefen seriell nach Abschluss der Gradle-Regressionstests. Ausgangsrevision war `6f2851973a6b228f9628aac51f999ab21dcb7acf`, Endstand `60f8b5e47716a0a2e5dab9fe606e5eff3d18a304`. [560 Rohmesszeilen](results/tpcc-final-samples.csv) · [JARs, Reihenfolge und Zustände](results/tpcc-final-series.json)

| Kennzahl | Ausgangsstand | Endstand | Änderung der Mediane | Paar 1 (AB) | Paar 2 (BA) | Paar 3 (AB) | Paar 4 (BA) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Commits/s | 144,40 | 156,28 | +8,22 % | +10,71 % | +10,17 % | +8,18 % | +5,15 % |
| Erfolgreiche NewOrders/min | 3.879,78 | 4.198,85 | +8,22 % | +10,71 % | +10,17 % | +8,18 % | +5,15 % |
| NewOrder, ms/Versuch | 9,2661 | 9,1235 | −1,54 % | −3,45 % | −2,19 % | −1,75 % | +0,44 % |
| Payment, ms/Versuch | 2,8581 | 2,7607 | −3,41 % | −6,80 % | −5,71 % | −3,22 % | +1,32 % |
| OrderStatus, ms/Versuch | 1,7180 | 1,6513 | −3,88 % | −4,31 % | −3,79 % | −3,63 % | −2,15 % |
| Delivery, ms/Versuch | 25,1586 | 23,9066 | −4,98 % | −9,50 % | −7,56 % | −3,71 % | +2,06 % |
| StockLevel, ms/Versuch | 11,1419 | 1,7125 | −84,63 % | −83,51 % | −85,75 % | −84,11 % | −84,43 % |

StockLevel benötigte in allen vier Paaren deutlich weniger Zeit. Dazu passt die separate Messreihe, in der allein die JDBC-SQL-Übersetzung für den Indexzugriff die Latenz um 83,50 % senkte. Delivery wurde im Gesamtvergleich in drei Paaren schneller, im vierten um 2,06 % langsamer. Der Anteil der DML-Syntaxkopie am gemessenen Delivery-Unterschied lässt sich aus diesen Prozesspaaren nicht bestimmen. [StockLevel mit isolierter Adapteränderung](stock-level.md) · [Isolierte DML-Vorbereitung](delivery-dml.md)

## Einzelmaßnahme für vorbereitete UPDATEs und DELETEs

Zwei frisch gemessene Prozesspaare vergleichen den vorherigen Produktstand `6f2851973a6b228f9628aac51f999ab21dcb7acf` mit demselben Server, in dessen SQL-Plugin ausschließlich die kompilierten Klassen von `SqlProcessor` ersetzt wurden. Der neue Pfad kann bei wiederholter Ausführung einfacher parametrisierter UPDATEs und DELETEs den vorbereiteten Syntaxbaum kopieren. Der isolierte Test der vier Delivery-Anweisungen maß 36,405 → 1,680 µs je Syntaxvorbereitung. Die vollständige Delivery-Transaktion belegte beim Einzelterminal im Median der beiden Prozesse **25,0005 → 24,8040 ms**. In einem Paar sank die Latenz, im anderen stieg sie. Auch der Gesamtdurchsatz änderte sich in entgegengesetzte Richtungen. [Isolierte Messung und SQL-Abdeckung](delivery-dml.md) · [280 Rohmesszeilen](results/tpcc-dml-only-samples.csv) · [JARs, Reihenfolge und Zustände](results/tpcc-dml-only-series.json)

| Kennzahl | Ausgangsstand | DML-Änderung | Änderung der Mediane | Paar 1 (AB) | Paar 2 (BA) |
|---|---:|---:|---:|---:|---:|
| Commits/s | 145,88 | 143,86 | −1,38 % | +0,94 % | −3,71 % |
| Erfolgreiche NewOrders/min | 3.919,46 | 3.865,25 | −1,38 % | +0,94 % | −3,71 % |
| NewOrder, ms/Versuch | 9,1709 | 9,3043 | +1,45 % | −0,58 % | +3,47 % |
| Payment, ms/Versuch | 2,8313 | 2,8700 | +1,37 % | −1,54 % | +4,26 % |
| OrderStatus, ms/Versuch | 1,6290 | 1,7386 | +6,72 % | +2,79 % | +10,54 % |
| Delivery, ms/Versuch | 25,0005 | 24,8040 | −0,79 % | −4,64 % | +3,12 % |
| StockLevel, ms/Versuch | 10,4107 | 11,0709 | +6,34 % | +5,74 % | +6,96 % |

## Zwischenmessung mit gleichzeitig laufenden Tests

Die Zwischenmessung vor der Änderung an der Tabellenstatistik verwendete das JAR mit SHA-256 `fce43067d0170f5725eda400329836465b7257a60f7f5bfb4227272269da1b3a` und erreichte **145,51 → 155,55 Commits/s (+6,90 %)**. Die vier Serverpaare lieferten +5,72 %, −17,99 %, +9,71 % und +7,71 %. Zwischen 13:01:50 und 13:03 Uhr MEZ liefen auf dem Host zusätzliche Gradle-Aufgaben. Dieser Zeitraum überlappt mit den ersten beiden Paaren. Im zweiten Kandidatenprozess lagen alle zehn gewerteten Fenster zwischen 755 und 923 ms, die drei übrigen Kandidatenprozesse benötigten je Fenster 586 bis 710 ms. Die separate Hauptmessung im Anschluss ermöglicht den Vergleich unter kontrollierter Hostlast. [560 Rohmesszeilen](results/tpcc-interim-samples.csv) · [JARs, Reihenfolge und Zustände](results/tpcc-interim-series.json)

| Kennzahl | Ausgangsstand | Zwischenstand | Änderung der Mediane | Paar 1 (AB) | Paar 2 (BA) | Paar 3 (AB) | Paar 4 (BA) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Commits/s | 145,51 | 155,55 | +6,90 % | +5,72 % | −17,99 % | +9,71 % | +7,71 % |
| Erfolgreiche NewOrders/min | 3.909,36 | 4.179,11 | +6,90 % | +5,72 % | −17,99 % | +9,71 % | +7,71 % |
| NewOrder, ms/Versuch | 9,2024 | 9,1848 | −0,19 % | +0,38 % | +29,75 % | −2,04 % | −0,76 % |
| Payment, ms/Versuch | 2,8309 | 2,7714 | −2,10 % | −0,21 % | +29,42 % | −4,46 % | −5,17 % |
| OrderStatus, ms/Versuch | 1,6516 | 1,6642 | +0,77 % | +1,13 % | +41,50 % | −2,89 % | +0,29 % |
| Delivery, ms/Versuch | 24,7680 | 23,5248 | −5,02 % | −6,54 % | +27,57 % | −11,37 % | −3,92 % |
| StockLevel, ms/Versuch | 10,6141 | 1,7972 | −83,07 % | −81,09 % | −81,58 % | −83,72 % | −83,62 % |

## Messung und Kontrolle

Alle fünf OLTPBench-Prozeduren laufen auf einem vollständig geladenen Warehouse mit zehn Distrikten und elf expliziten Indizes. Ein Terminal ohne Denkzeit greift über Prism/JDBC 3.1 auf einen Polypheny-Server mit HSQLDB zu. Pro Prozess laufen zuerst vier Aufwärmfenster, danach zehn Messfenster mit je 45 NewOrders, 43 Payments und je vier Aufrufen von OrderStatus, Delivery und StockLevel. Laden, Indexaufbau und Zustandsprüfungen liegen außerhalb der gemessenen Fenster. Eingabewerte und Transaktionsreihenfolge sind auf beiden Ständen gleich. Die Server starten nacheinander in frischen, netzwerkisolierten Linux/arm64-Containern mit maximal 2 GiB Server-Heap und 768 MiB Client-Heap. Dieses Entwicklungsprofil enthält 40 gewertete Delivery-Versuche pro Prozess. [Workload und Anpassungen](../tpcc.md) · [Client](../TpccJdbc.java) · [Containerstart](../tpcc-container.sh)

Für jeden Prozess teilen wir die 996 erfolgreichen Commits durch die Summe seiner zehn Fensterzeiten. Die mittlere Transaktionslatenz verwendet die Gesamtzeit aller Versuche des jeweiligen Typs, einschließlich erwarteter Rollbacks. Die Tabellen nennen den Median dieser Prozesskennzahlen je Stand sowie die relative Änderung der beiden Mediane. Die Paarspalten zeigen jeweils die Änderung des Kandidaten gegenüber dem Ausgangsstand im selben Serverpaar. Ein höherer Durchsatz und eine niedrigere Latenz bedeuten eine Verbesserung. Die geringe Paarzahl begrenzt die Aussagekraft bei kleinen Unterschieden. [Auswertung](../tpcc-collect.py)

Jeder Server schrieb in den zehn Messfenstern 446 NewOrders fest. Die übrigen vier NewOrders endeten in den gleichen Fenstern mit dem erwarteten Rollback. Die acht Bestandskennzahlen und die Prüfsummen von OrderStatus und StockLevel stimmten nach jedem Fenster mit den Referenzläufen der vorherigen Reihe überein. Nach insgesamt 1.400 Transaktionsversuchen standen 30.621 Aufträge, 30.602 Historienzeilen, 9.061 offene Aufträge, 560 ausgelieferte Aufträge und 306.045 Auftragspositionen in der Datenbank. Die ausgewiesenen Zahlungen summierten sich auf 1.769.555,95, die Kundensalden auf 25.393.499,08 und die nächsten Auftragsnummern der Distrikte auf 30.631. [Referenzzustände](../results/tpcc-series.json)

## Reproduktion

Die frühere TPC-C-Anleitung erzeugt den festgelegten OLTPBench-Client, Treiber und Bibliotheken unter `$work` und setzt das Image in `$image`. Als Ausgangsserver dieser Reihe dient das dort für Revision `6f2851973a6b228f9628aac51f999ab21dcb7acf` gebaute JAR. Der gemessene Ausgangsserver hat SHA-256 `f76371333b97a6d31a2b689afa076382c5116c7b2f66f842e452f754d86f1801`, der auf den DML-Pfad beschränkte Server `f491de1538741d6531e014a2b9a979e9efbf09a1254bb69962c8b11b14ba7935`. Der folgende Build reproduziert die isolierte Quelländerung in einem eigenen Worktree und verwendet den Vergleichsrunner aus dem aktuellen Repository. [Build und Client-Vorbereitung](../tpcc.md#vorbereitung) · [Image und Runner](../tpcc.md#gepaarte-messung)

```sh
BASE_JAR="$work/after/dbms/build/libs/dbms-0.10.1-SNAPSHOT.jar"
dml_tree="$work/dml-server"
git worktree add --detach "$dml_tree" 6f2851973a6b228f9628aac51f999ab21dcb7acf
source_file=plugins/sql-language/src/main/java/org/polypheny/db/sql/SqlProcessor.java
git show "54b886b5bd1ffe57c3b86f1e7a316c84c913f679:$source_file" > "$dml_tree/$source_file"
(cd "$dml_tree" && ./gradlew -PwithoutpullingUi=true :dbms:shadowJar)
DML_JAR="$dml_tree/dbms/build/libs/dbms-0.10.1-SNAPSHOT.jar"
python3 tools/performance/tpc/tpcc-compare.py "$BASE_JAR" "$DML_JAR" \
    "$work/jdbc.jar" "$lib" "$work/client/classes" "$work/dml-pairs" \
    --image "$image" --pairs 2 --warmups 4 --samples 10
```

Für den Gesamtvergleich wird derselbe Ausgangsserver mit der Distribution der vollständigen Revision `60f8b5e47716a0a2e5dab9fe606e5eff3d18a304` gepaart. Der Versuch verwendete das Server-JAR mit SHA-256 `acae9c4a4b7437486230beb8a1aa246922489f666159ddc5f81a66ab26b3d1d3`.

```sh
final_tree="$work/blockers-final"
git worktree add --detach "$final_tree" 60f8b5e47716a0a2e5dab9fe606e5eff3d18a304
(cd "$final_tree" && ./gradlew -PwithoutpullingUi=true :dbms:shadowJar)
FINAL_JAR="$final_tree/dbms/build/libs/dbms-0.10.1-SNAPSHOT.jar"
python3 tools/performance/tpc/tpcc-compare.py "$BASE_JAR" "$FINAL_JAR" \
    "$work/jdbc.jar" "$lib" "$work/client/classes" "$work/final-pairs" \
    --image "$image" --pairs 4 --warmups 4 --samples 10
```

Der Runner schreibt unterhalb des Zielverzeichnisses die Originalausgaben je Server und exportiert `samples.csv` und `series.json`. Fenster −3 bis 0 sind Aufwärmfenster. Das Manifest enthält die SHA-256-Prüfsummen von Servern, Client, Treiber, Bibliotheken und der exportierten CSV sowie die Reihenfolge der Läufe und den geprüften Zustand nach jedem Fenster. [Vergleichsrunner](../tpcc-compare.py)

Die Paarspalten lassen sich aus den Originalausgaben nachrechnen. Die folgenden Befehle geben für jedes finale Paar die beiden Prozesswerte und deren prozentuale Änderung aus.

```sh
for i in 1 2 3 4; do
    python3 tools/performance/tpc/tpcc-collect.py "$work/final-pairs/pair-$i.csv" \
        "$work/final-pairs/$i-before/client.csv" "$work/final-pairs/$i-after/client.csv"
done
```
