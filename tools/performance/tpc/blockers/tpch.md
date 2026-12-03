# TPC-H-Kontrollreihe nach den Änderungen am Join-Planer und JDBC-Adapter

Der Ausgangsstand ist das veröffentlichte `final3.jar` des vorherigen Vergleichs, SHA-256 `f76371333b97a6d31a2b689afa076382c5116c7b2f66f842e452f754d86f1801`. Es enthält bereits die Joinregel für Q19. Der Endstand mit SHA-256 `acae9c4a4b7437486230beb8a1aa246922489f666159ddc5f81a66ab26b3d1d3` enthält zusätzlich die schlüsselbewusste Join-Reihenfolge, die Behandlung von SQL-NULL bei Enumerable-Joins und die atomare Aktualisierung der Tabellenstatistiken. Der Vergleich untersucht die Gesamtwirkung dieser und der übrigen Änderungen zwischen beiden Revisionen. [Ausgangsrevision](https://github.com/polypheny/Polypheny-DB/commit/6f2851973a6b228f9628aac51f999ab21dcb7acf) · [Endrevision](https://github.com/polypheny/Polypheny-DB/commit/60f8b5e47716a0a2e5dab9fe606e5eff3d18a304) · [Frühere Messreihe](../tpch.md)

## Ergebnis auf dem Endstand

Auf beiden Ständen bestanden **alle 22 Abfragen** und insgesamt **352 von 352 Ergebnisprüfungen**. Die Summe der kalten Abfragemediane sank von **7,251 auf 7,110 Sekunden** (−1,95 %), die Summe der warmen Mediane von **1,229 auf 1,116 Sekunden** (−9,17 %). Dabei zählt jede der 22 Abfragen einmal. Q5 trug 105,73 ms zur gesamten warmen Zeitersparnis von 112,78 ms bei. Kalt waren zwölf Abfragen schneller, warm elf. [Alle 22 Abfragen](results/tpch-queries.csv) · [352 Rohmessungen](results/tpch-samples.csv) · [JAR-, Client- und Fixture-Prüfsummen](results/tpch-series.json)

| Abfrage | Kalt vorher → nachher | Warm vorher → nachher | Beobachtung |
|---|---:|---:|---|
| Q5 | 345,58 → 229,84 ms | 139,01 → 33,27 ms | 1,50-fach kalt und 4,18-fach warm. |
| Q7 | 299,10 → 297,18 ms | 51,72 → 44,43 ms | Der warme Median sank um 7,29 ms. |
| Q8 | 234,63 → 242,00 ms | 34,70 → 32,84 ms | Die kalte und warme Messung änderten sich in verschiedene Richtungen. |
| Q9 | 264,29 → 261,11 ms | 56,09 → 52,46 ms | Der warme Median sank um 3,63 ms. |
| Q15 | 271,76 → 270,84 ms | 85,25 → 89,11 ms | Größter absoluter Anstieg im warmen Vergleich. |
| Q17 | 473,89 → 524,51 ms | 34,90 → 37,52 ms | Größter absoluter Anstieg im kalten Vergleich. |

Die separate Diagnose mit 100-facher Datenmenge beobachtete auf dem Endstand die tatsächlichen Tabellenkardinalitäten für alle sechs Q5-Eingaben. In einem schnellen Basislauf waren zwei Zähler zu niedrig. Beide Diagnoseaufrufe verwendeten denselben physischen Plan und dieselben Bytes im Store-SQL. Die SF1-Paarmessungen und die gesondert profilierten Ausführungen sind im SF1-Bericht ausgewiesen. [SF1-Bericht](tpch-sf1.md) · [Einzelbelege für die Tabellenstatistik](results/tpch-sf1-q5-plan-statistics.csv)

## Zwischenmessung vor der Korrektur des Merge Join bei SQL-NULL

Die erste vollständige Kontrollreihe untersuchte den Zwischenstand mit der SHA-256-Prüfsumme `a7c929cd3e5163abc3c4ba7a94647f6a94debb9b0b3d83e2feeda3be0c38eb38`. Beide Stände bestanden alle 22 Abfragen und zusammen alle 352 Ergebnisprüfungen. Die Summe der kalten Mediane sank von 7,232 auf 7,178 Sekunden (−0,74 %), die Summe der warmen Mediane von 1,243 auf 1,117 Sekunden (−10,14 %). Für Q5 sank die kalte Zeit von 344 auf 231 ms (1,49-fach) und die warme Zeit von 137,07 auf 31,72 ms (4,32-fach). Q7 brauchte warm 43,71 statt 41,41 ms. [Code des Zwischenstands](https://github.com/polypheny/Polypheny-DB/commit/54b886b5bd1ffe57c3b86f1e7a316c84c913f679) · [Messmanifest](results/tpch-interim-series.json)

## Messverfahren

Eine separate Diagnoseaufzeichnung bei SF 0,01 erfasste die physischen Pläne von Q5, Q7, Q8 und Q9 auf dem Ausgangsstand und dem Zwischenstand `54b886b5b`. Je Stand führte ein frisch geladener Server die vier Abfragen in dieser Reihenfolge jeweils einmal aus. Das TRACE-Log von `org.polypheny.db.processing.AbstractQueryProcessor` lieferte den physischen Plan. Im Server registrierte `Hook.QUERY_PLAN.add(sql -> ...)` die vollständigen SQL-Texte des JDBC-Adapters. Bei Q5 unterscheiden sich beide Aufzeichnungen. Im neuen Plan kommt CUSTOMER erst hinzu, nachdem LINEITEM bereits mit den jahresgefilterten ORDERS verknüpft wurde. Bei Q7, Q8 und Q9 waren die Pläne und die SQL-Texte je Abfrage bytegleich. Q7 erzeugte zwei Store-Statements, Q8 und Q9 jeweils eins. Alle acht Ergebnisse entsprachen der Referenz. [Physische Pläne und SQL](results/tpch-plan-controls.txt) · [SHA-256 je Plan und SQL-Text](results/tpch-plan-controls.csv)

DBGEN erzeugt bei Skalierungsfaktor 0,01 insgesamt 86.805 Zeilen. QGEN liefert die Parameter für Q1–Q22. Das Profil `comparison` verwendet bei Q1 eine höhere Rechenpräzision für die Mittelwerte und bei Q11 einen quotierten Alias. DuckDB 1.3.2 berechnet auf den ursprünglichen Abfragen die erwarteten 575 Ergebniszeilen. Beide Builds verwenden identische SQL-Texte und denselben Treiber, Client und Datensatz. [Fixtures und SQL-Prüfsummen](../results/tpch-fixture.json) · [Daten- und Referenzerzeugung](../tpch.md#daten-und-referenzergebnisse-erzeugen)

Pro Abfrage laufen zwei Serverpaare abwechselnd in den Reihenfolgen AB und BA. Jeder der 88 isolierten Container startet einen frischen Server mit 2 GiB maximalem Heap, lädt die acht Tabellen und kontrolliert deren Zeilenzahlen. Ein JDBC-Client misst auf derselben Verbindung den ersten Aufruf kalt und anschließend drei Wiederholungen warm. Die Dauer enthält Planung, Ausführung, vollständiges Lesen des Resultsets und Commit. Der Zellenvergleich mit der Referenz folgt außerhalb der Zeitmessung. Die Frist von 45 Sekunden gilt pro Ausführung. Die Server laufen nacheinander. [Runner für die Paarvergleiche](../tpch_compare.py) · [JDBC-Client](../TpchJdbc.java)

Für den kalten Vergleich zählt der Median der beiden ersten Messungen jeder Variante. Für den warmen Vergleich zählt je Server zunächst der Median seiner drei Wiederholungen, danach der Median der beiden Servermediane. Die zwei Prozesspaare begrenzen die Aussagekraft bei kleinen Zeitunterschieden. Das Profil mit einem einzigen Client, kleinem Datensatz und ohne Refresh-Streams liefert eine Entwicklungsmessung. [Berechnung der Kennzahlen](../tpch_collect.py)

## Reproduktion

Die Anleitung der vorherigen Reihe erzeugt Kit, Fixture, Treiber und Client im Arbeitsverzeichnis `$work` und setzt das Temurin-17-Containerimage in `$image`. `BEFORE_JAR` verweist auf den oben genannten Ausgangsstand, `AFTER_JAR` auf die untersuchte neue Distribution. [Vorbereitung](../tpch.md#vergleich-zweier-polypheny-builds)

```sh
python3 tools/performance/tpc/tpch_compare.py "$BEFORE_JAR" "$AFTER_JAR" \
    "$work/jdbc.jar" "$work/classes" "$work/sf001" "$work/blockers" \
    --image "$image" --pairs 2 --warmups 0 --samples 4 --budget 45 --profile comparison --server-heap-gib 2
python3 tools/performance/tpc/tpch_collect.py "$work/blockers" "$work/blockers/queries.csv"
```
