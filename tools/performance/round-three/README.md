# Polypheny-DB · dritte Performance-Runde

Gemessen am 2. Dezember 2026 gegen den Quellstand mit allen 15 Verbesserungen aus den ersten beiden Runden. Diese Runde umfasst zehn weitere Engpässe in Abfrageplanung, SQL, MQL, Cypher, Transaktionsverwaltung und Katalogaufbau. Die Arbeitslasten bilden die jeweiligen Aufrufpfade mit festgelegten Eingaben ab. [Runde eins](../README.md) · [Runde zwei](../round-two/README.md)

## Wirkung je Maßnahme

Die Zeiten gelten für den angegebenen Arbeitsumfang. „Gesamt“ vergleicht den Stand nach Runde zwei mit dem Stand nach allen zehn Änderungen. „Einzeln“ gibt den Faktor an, wenn ausschließlich die betreffende Änderung aktiv ist. Alle zehn Maßnahmen verkürzten die Laufzeit in beiden Vergleichen.

| Arbeitsumfang je Durchlauf | Vorher (ms) | Nachher (ms) | Gesamt | Einzeln | Heap vorher → nachher (MB) |
|---|---:|---:|---:|---:|---:|
| 32 SQL-Hexliterale à 1 KiB dekodieren und byteweise prüfen | 6,045 | 0,0221 | 273,7× | 294,7× | 5,434 → 0,069 |
| 2.048 Cypher-Zeitwerte als Text ausgeben | 2,133 | 0,0903 | 23,6× | 21,1× | 3,550 → 0,505 |
| 1.024 Ausschnitte à 16 Byte aus 8-KiB-Binärwerten lesen | 0,231 | 0,0122 | 18,9× | 16,8× | 8,471 → 0,033 |
| 4.096 globale XA-Kennungen erzeugen und die Transaktions-ID auslesen | 0,627 | 0,0409 | 15,3× | 15,0× | 2,064 → 0,885 |
| Snapshot mit 512 Gruppen und 2.048 Partitionen aufbauen und prüfen | 2,889 | 0,195 | 14,8× | 15,1× | 0,834 → 0,698 |
| 8.192 Vergleiche von Planeigenschaften ausführen | 0,871 | 0,0612 | 14,2× | 14,4× | 3,473 → 0 |
| Konverterpfade für 40 Konventionen und 80 Kanten aufbauen | 0,258 | 0,0404 | 6,40× | 4,44× | 0,109 → 0,088 |
| 128 Projektionen mit je 128 Spalten auf Permutation prüfen | 0,147 | 0,0392 | 3,76× | 3,40× | 0,868 → 0,138 |
| MQL-Summe und -Durchschnitt für 64 Gruppen à 512 Ganzzahlen bilden | 0,142 | 0,0414 | 3,42× | 2,74× | 1,314 → 0,003 |
| 2.048 Datumsangaben in drei Cypher-Formaten parsen | 0,561 | 0,222 | 2,53× | 2,25× | 2,159 → 0,618 |

## Wirkung am JDBC-Client

Der Client schickte pro Messwert 16 unterschiedliche `SELECT X'…'` mit je 1 KiB Binärdaten an eine lokale Prism-Verbindung. Vom ersten Aufruf bis zum Schließen des letzten Resultsets vergingen **25,531 ms vor und 21,707 ms nach der Änderung**, also **15,0 % weniger Zeit**. Die beiden Fork-Mediane lagen vor der Änderung bei 26,048 und 25,014 ms, danach bei 20,862 und 22,552 ms.

Der Test verwendete denselben JDBC-Client und dieselben Eingaben wie Runde zwei. Für diese Runde wurden beide vollständigen DBMS-Stände neu gebaut und gemessen. Die eingebettete SQL-Parserklasse entsprach in beiden JARs dem jeweiligen Build. Die vier Server- und Client-Paare liefen in der Reihenfolge vorher, nachher, nachher, vorher unter Linux/arm64 in Docker mit Temurin 17.0.21+9, JDBC 3.1 und Standardstore HSQLDB. Jedes Paar prüfte 176 verschiedene Abfragen einschließlich der Aufwärmläufe, insgesamt 704. Alle Einzelwerte wurden byteweise geprüft. Die Prüfsummen aller 28 Messwerte stimmten auch mit der vorigen Runde überein. Die Abfragen enthalten ausschließlich Literale und benötigen keinen Tabellenzugriff. Für Produktionsdurchsatz und andere Abfragemischungen wäre eine eigene Messung erforderlich. [JDBC-Rohdaten](jdbc.csv) · [JDBC-Client](../jdbc/BinaryLiteralJdbc.java)

## Kontrollfälle und Nachbesserung

| Kontrollfall je Durchlauf | Vorher (ms) | Nachher (ms) | Beobachtung |
|---|---:|---:|---|
| MQL mit 64 Gruppen à 512 gemischten Zahlen | 0,394 | 0,352 | 2,110 statt 3,082 MB alloziert. Die JVM-Mediane streuen und überlappen sich. |
| Snapshot mit einer Gruppe und einer Partition | 0,0116 | 0,0069 | 10.224 statt 10.712 Byte alloziert. |
| Konvertergraph mit 4 Konventionen und 8 Kanten | 0,00225 | 0,00167 | Im kleinen Graphen kosten die zusätzlichen Arbeitslisten 560 Byte pro Durchlauf (2.984 → 3.544 Byte). |

Die erste Fassung der MQL-Änderung wechselte bei der ersten Gleitkommazahl auch für spätere Ganzzahlen zur teureren Addition. In einer ersten Serie mit drei JVMs stieg die Zeit für die Mischlast von 0,393 auf 0,420 ms, die Allokation von 3,082 auf 4,065 MB. Danach wurden Ganzzahl- und Gleitkommasummen getrennt geführt. Die endgültige Mischlast umfasst 75 % Ganzzahlen und je 12,5 % DOUBLE und DECIMAL. [MQL-Zwischenmessung](interim-mql.csv) · [Endgültige Vergleichswerte](samples.csv)

## Ursachen und Änderungen

1. **SQL-Hexliterale.** Der Parser wandelte den Inhalt eines `X'…'`-Literals über `BigInteger` in Binärtext und anschließend wieder in Bytes um. Der reguläre Pfad dekodiert Hexziffern direkt. Bei ungerader Ziffernzahl ergänzt er vorne eine Null. Die öffentliche Factory verwendet bei Sonderformen wie Unicode-Ziffern weiterhin die bisherige Konvertierung. Gemessen wird das Einlesen des Literals. Runde zwei hatte bereits die nachgelagerte Ermittlung seiner Typbreite beschleunigt. [SqlLiteral.java](../../../plugins/sql-language/src/main/java/org/polypheny/db/sql/language/SqlLiteral.java)
2. **Cypher-Zeitausgabe.** Zeitwerte mit Nachkommastellen erzeugten für Stunde, Minute und Sekunde einen Formatter und für den Sekundenbruchteil einen `BigDecimal`. Die Ausgabe verwendet jetzt die ISO-Darstellung von `LocalTime` und kürzt deren aufgefüllte Nachkommastellen. Der Test umfasst lokale und offsetbehaftete Zeiten mit ganzen Sekunden bis hin zu Nanosekunden. [PolyCypherTemporal.java](../../../core/src/main/java/org/polypheny/db/type/entity/temporal/PolyCypherTemporal.java)
3. **SQL-Binärausschnitte.** Für einen kurzen Abschnitt klonte die lokale Ausführung den gesamten Eingabewert beim Aufbau eines `ByteString` und kopierte das Teilergebnis erneut. `SUBSTRING` kopiert jetzt den angeforderten Bereich direkt in das Ergebnisarray. Auch Kürzen und Auffüllen binärer Werte verwenden diesen Weg. Der Benchmark prüft für jeden Ausschnitt alle zurückgelieferten Bytes. [Functions.java](../../../core/src/main/java/org/polypheny/db/functions/Functions.java)
4. **Transaktionskennungen.** Der Transaktionsmanager erzeugt zum Start einer Transaktion eine `PolyXid`. Zuvor durchlief jede 64-Bit-Hälfte einer Kennung ein temporäres Bytearray. Der Code liest und schreibt die Hälften jetzt direkt in den XA-Datenfeldern in Big-Endian-Reihenfolge. Der Test verwendet vorbereitete UUIDs und misst das Erzeugen von Kennungen und das Auslesen ihrer Transaktions-ID. [PolyXid.java](../../../core/src/main/java/org/polypheny/db/transaction/PolyXid.java)
5. **Katalog-Snapshots.** Zum Erstellen des Gruppenindexes durchlief der Katalog sämtliche Partitionen einmal je Gruppe. Er ordnet die Partitionen jetzt in einem einzigen Durchlauf ihren bekannten Gruppen zu und veröffentlicht unveränderliche Mitgliederlisten in bisheriger Reihenfolge. Fehlen relationale Gruppen, wird der leere Index unmittelbar zurückgegeben. Gemessen wird der vollständige Aufbau des Allocation-Snapshots einschließlich der Prüfung aller Gruppen. [AllocSnapshotImpl.java](../../../core/src/main/java/org/polypheny/db/catalog/snapshot/impl/AllocSnapshotImpl.java)
6. **Planeigenschaften.** Der Volcano-Planer prüft häufig, ob ein Plan die verlangten Eigenschaften erfüllt. Jeder Vergleich konstruierte zwei Streams und führte sie mit `zip` zusammen. Jetzt vergleicht eine Schleife die vorhandenen Trait-Paare und bricht an der ersten Abweichung ab. Der Test umfasst auch unterschiedlich lange Anforderungen. [AlgTraitSet.java](../../../core/src/main/java/org/polypheny/db/plan/AlgTraitSet.java)
7. **Konvertierung zwischen Ausführungskonventionen.** Beim Aufbau des Konvertierungsgraphen verglich der Planer in jedem Schritt die Kanten mit allen bisher bekannten Pfaden. Er erweitert jetzt nur die zuletzt entdeckten kürzesten Pfade anhand ihres Startknotens. Eine unabhängige Breitensuche prüft vor der Zeitmessung alle 1.600 Knotenpaare auf Erreichbarkeit, Länge und konkrete Wegwahl. [Graphs.java](../../../core/src/main/java/org/polypheny/db/util/graph/Graphs.java)
8. **Spaltenpermutationen.** `Project.getPermutation()` führte zusätzlich zur Permutation eine Menge bereits verwendeter Eingabespalten. Die schon vorhandene inverse Zuordnung zeigt direkt, ob eine Spalte einer früheren Ausgabe zugeordnet wurde. Von den 128 Testprojektionen sind 96 gültige Permutationen und 32 enthalten eine späte Doppelung. [Project.java](../../../core/src/main/java/org/polypheny/db/algebra/core/Project.java)
9. **MQL-Summe und -Durchschnitt.** Bei ganzzahligen Eingaben bildete der Akkumulator für jede Zeile eine neue Dezimalsumme. Jetzt summiert er Ganzzahlen exakt in einem `long` und wechselt für diesen Teilsaldo bei Überlauf zu `BigDecimal`. Endliche Gleitkommazahlen erhalten einen eigenen exakten Teilsaldo. Beide werden vor der Decimal128-Rundung kombiniert. Die Verarbeitung der Decimal128-Eingaben folgt weiter ihrer Eingabereihenfolge. Die Arbeitslast prüft Summe und Durchschnitt gruppenweise. [MqlNumericAccumulator.java](../../../core/src/main/java/org/polypheny/db/functions/MqlNumericAccumulator.java)
10. **Cypher-Datumsparser.** Der Parser versuchte Woche, Quartal, erweitertes und kompaktes Kalenderformat nacheinander. Er wählt die passende Grammatik jetzt anhand der Eingabe und liest Zifferngruppen über ihre Grenzen im Originalstring. Die Messung verarbeitet 75 % erweiterte Kalenderdaten und je 12,5 % kompakte Kalenderdaten und Ordinaldaten. [CypherTemporalInstants.java](../../../core/src/main/java/org/polypheny/db/functions/CypherTemporalInstants.java)

## Korrektheit

335 Tests bestanden, zwei Core-Tests waren übersprungen. Die vollständige Core-Suite lieferte 261 bestandene Tests und der File-Adapter sechs. Dazu kamen 45 ausgewählte SQL- und Volcano-Planertests, elf DBMS-Tests für Katalog, Planung und Cypher sowie zwölf MQL-Integrationstests für Aggregationen.

Die Regressionstests prüfen unter anderem das XA-Byteformat für lokale und globale Transaktionen und entfernte Zweige, die Ausgabe von Sekundenbruchteilen, die Typ- und Skalenregeln von MQL nach einem Überlauf, die Reihenfolge der Partitionsgruppenmitglieder sowie gleich lange Konverterpfade und Zyklen. Ein zusätzlicher Vergleich mit Runde zwei lieferte für 7.808 Zwischenstände gemischter Aggregationen und 568 Datumsfälle gleiche Ergebnisse. [XA-Byteformat](../../../core/src/test/java/org/polypheny/db/transaction/PolyXidTest.java) · [MQL-Präzision](../../../core/src/test/java/org/polypheny/db/functions/MqlNumericAccumulatorTest.java) · [Konverterpfade](../../../core/src/test/java/org/polypheny/db/util/graph/DirectedGraphTest.java) · [Katalogzuordnung](../../../dbms/src/test/java/org/polypheny/db/catalog/AllocCatalogTest.java)

## Messverfahren und Reproduktion

Für jeden Lastfall laufen beide Varianten mit identischem Benchmarkcode, deterministischen Eingaben und eigener JVM. Jede JVM wärmt mindestens vier Durchläufe und mindestens 500 ms auf. Danach folgen sieben Einzelmessungen. Die Hauptreihe umfasst drei JVM-Paare je Lastfall mit wechselnder Startreihenfolge. Der Tabellenwert ist der Median der drei JVM-Mediane. Allokationen stammen vom ausführenden Thread und werden als dezimale MB angegeben. Die Operatorreihen liefen seriell unter macOS 27.2 auf arm64 mit Temurin 17.0.16+8 und 512 MiB festem Java-Heap.

Der Vorablauf prüfte alle zehn Lastfälle und die drei Kontrollen. Danach erhielt der Katalogaufbau einen direkten Rücksprung für Snapshots ohne relationale Partitionsgruppen. Für die Zurechnung lief jeder der zehn Hauptfälle zusätzlich gegen die Basis mit nur der zugehörigen geänderten Klasse samt inneren Klassen. Jede Seite dieses Einzelvergleichs lief in einer eigenen JVM. Die Prüfsummen werden bei jedem Paar kontrolliert. [Vorablauf](pilot.csv) · [Hauptreihe](samples.csv) · [Isolierte Änderungen](single-change.csv)

Basis ist Commit `24ad3696139f113ddb9a0a32271a4adf7ebad144` mit dem gemessenen Git-Baum `6d762316d4474874d84582c02aa5369b4aeae9be`. Aus dem geänderten Checkout mit JDK 17 in `JAVA_HOME`, Python 3 und den Projektabhängigkeiten lassen sich die Messungen wiederholen.

```sh
basis=$(mktemp -d)
git archive 24ad3696139f113ddb9a0a32271a4adf7ebad144 | tar -x -C "$basis"
kandidat=$(mktemp -d)
git archive 3cdf0d8421d4a46e4e3627bb58161cedd3222bc2 | tar -x -C "$kandidat"
python3 "$kandidat/tools/performance/compare.py" "$basis" "$kandidat" /tmp/polypheny-runde3.csv --cases \
    transaction-id binary-slice mql-sum cypher-date hex-literal partition-groups time-text \
    trait-tests conversion-graph field-permutation small-groups mql-mixed small-graph
python3 "$kandidat/tools/performance/isolate.py" "$basis" "$kandidat" /tmp/polypheny-runde3-einzeln.csv --round-three
```

Für die zehn Hauptfälle genügt `--round-three` am Vergleichstreiber. Mit `--cases` lassen sich einzelne Lastfälle oder Kontrollen auswählen. `--skip-build` nutzt bereits gebaute Klassenpfade. [Vergleichstreiber](../compare.py) · [Zuordnung der Einzeländerungen](../isolate.py)

Der JDBC-Vergleich lässt sich mit dem Client der zweiten Runde wiederholen. In beiden Checkouts `./gradlew -PwithoutpullingUi=true :dbms:shadowJar` bauen. Jede Server- und Client-Instanz mit frischem Arbeitsverzeichnis und eigenem `POLYPHENY_HOME` starten. Die Server-JVM verwendete 256 MiB Startheap und 1 GiB Maximalheap, der Client maximal 256 MiB. [Startbefehle und JDBC-URL](../round-two/README.md#reproduktion)
