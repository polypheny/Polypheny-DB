# Polypheny-DB · fünfte Performance-Runde

Zehn weitere Engpässe wurden am 2. Dezember 2026 gegen den vollständigen Stand nach Runde vier gemessen. Die größten Zeitgewinne ergaben sich bei tabellenbezogenen Fremdschlüsseln, Gruppierungsmengen und der Namensvergabe in breiten Projektionen. Über eine lokale JDBC-Verbindung wurde zusätzlich gemessen, wie viel von der schnelleren Intervallvalidierung beim Client ankommt. [Übersicht aller Runden](../README.md) · [Vorherige Runde](../round-four/README.md)

## Wirkung je Maßnahme

„Gesamt“ vergleicht den gemeinsamen Stand nach allen zehn Änderungen mit dem Ausgangsstand. „Einzeln“ gibt den Faktor an, wenn ausschließlich die zugehörige Maßnahme aktiv ist. Alle zehn Hauptfälle waren in beiden Vergleichen schneller. Die Zeiten sind Mediane pro angegebenem Arbeitsumfang. Der Faktor entspricht der Zeit vorher geteilt durch die Zeit nachher.

| Arbeitsumfang je Durchlauf | Vorher (ms) | Nachher (ms) | Gesamt | Einzeln | Heap vorher → nachher (MB) |
|---|---:|---:|---:|---:|---:|
| Fremdschlüssel für 256 Tabellen mit je vier Schlüsseln nachschlagen | 0,708 | 0,0103 | 68,80× | 81,67× | 0,127 → 0,026 |
| 8.192 Gruppierungsmengen-Paare mit gemeinsamen Präfixen bis 191 Spaltenpositionen vergleichen | 0,816 | 0,0379 | 21,55× | 21,72× | 0,000 → 0,000 |
| Acht Rex-Programme mit je 512 Ausgaben und 75 % fehlenden Feldnamen erstellen | 2,686 | 0,141 | 19,06× | 14,14× | 0,544 → 0,610 |
| 16 Routingprojektionen mit je 384 Spalten aus vier überlappenden Teilplatzierungen bilden | 4,112 | 0,304 | 13,52× | 14,11× | 1,995 → 0,592 |
| Zwei Zeitfenster mit je 64 Treffern aus 4.096 Monitoringpunkten lesen | 0,688 | 0,0740 | 9,30× | 14,42× | 0,067 → 0,003 |
| 256 Dokumente mit je 16 Feldern einschließlich vier Unterdokumenten als Text ausgeben | 0,876 | 0,134 | 6,56× | 6,53× | 2,842 → 0,441 |
| 2.048 SQL-Intervallliterale mit fünf Zeitspannen und verschiedenen Präzisionen auswerten | 0,758 | 0,236 | 3,21× | 2,83× | 4,215 → 1,260 |
| 4.096 dreistufige Feldpfade bei MQL-Filtern auflösen | 0,278 | 0,151 | 1,84× | 1,92× | 1,411 → 0,514 |
| 4.096 Cypher-UNION-Zeilen mit je vier Spalten auf 256 verschiedene Zeilen reduzieren | 0,815 | 0,523 | 1,56× | 1,71× | 4,832 → 1,817 |
| 4.096 verschachtelte MQL-Feldvergleiche mit ARRAY-Pfad und Zahlenliteral hashen | 1,206 | 0,784 | 1,54× | 1,55× | 8,158 → 5,702 |

## Wirkung am JDBC-Client

Vier SELECT-Abfragen mit je 24 Intervallliteralen dauerten im Median **28,99 ms vorher und 29,51 ms nachher**. Das entspricht **1,78 % mehr Zeit**. Auf den vier Serverpaaren brauchte der endgültige Build zwischen 0,34 % und 8,07 % mehr Zeit. Der Median der sieben Messwerte jeder Instanz lag vorher bei 29,06 / 30,43 / 26,98 / 28,92 ms und nachher bei 29,16 / 31,34 / 29,16 / 29,85 ms.

Der Client schickte unterschiedliche SQL-Ausdrücke mit Intervallen vom Typ YEAR TO MONTH über Prism. Jede Abfrage prüfte alle 24 Ergebnisse auf Typ, Monate und Millisekunden. Mit vier Aufwärm- und sieben Messdurchläufen je Server ergaben sich 352 Abfragen, 8.448 geprüfte Intervallwerte und 56 Messwerte. Die Monatswerte und Prüfsummen stimmten mit einer unabhängigen Berechnung überein. Gemessen wurde vom ersten Abfrageaufruf bis zum Schließen des letzten Resultsets einschließlich der Ergebnisprüfung. Der Server verarbeitete Literale ohne Tabellenzugriff.

Die acht Server und zugehörigen Clients liefen frisch gestartet in Linux/arm64-Containern mit Temurin 17.0.21+9, dem Standardstore HSQLDB und JDBC 3.1. Die Startreihenfolge wechselte von Paar zu Paar. Die Klassen des SQL-Intervallqualifizierers und des In-Memory-Monitorings in den eingebetteten Plugins stimmten byteweise mit dem jeweiligen Build überein. [JDBC-Messwerte](jdbc.csv) · [JDBC-Arbeitslast](../jdbc/IntervalJdbc.java)

Ein erster vollständiger Vergleich vor der Nachbesserung am Monitoring ergab für dieselben Abfragen **29,37 ms vorher und 28,78 ms nachher** (1,99 % weniger Zeit). Die vier Paare dieser ersten Serie reichten von 6,67 % schneller bis 1,00 % langsamer. Über beide Serien ließ sich der Zeitgewinn der isolierten Intervallvalidierung am JDBC-Client nicht reproduzieren. [Erste JDBC-Serie](interim-jdbc.csv)

## Kontrollfälle und Zwischenmessungen

| Kontrollfall je Durchlauf | Vorher (ms) | Nachher (ms) | Faktor | Heap vorher → nachher (MB) |
|---|---:|---:|---:|---:|
| 16 Routingprojektionen mit je acht Spalten aus vier Teilplatzierungen | 0,0067 | 0,0040 | 1,65× | 0,040 → 0,015 |
| Zwei Monitoringfenster mit je 3.584 Treffern aus 4.096 Punkten | 0,714 | 0,550 | 1,30× | 0,128 → 0,132 |
| 256 MQL-Feldprüfungen in Arrays mit je acht Dokumenten | 0,0697 | 0,0565 | 1,23× | 0,334 → 0,242 |
| 8.192 Gruppierungsmengen-Paare mit Präfixen bis drei Spaltenpositionen | 0,0250 | 0,0247 | 1,01× | 0,000 → 0,000 |

Im ersten Durchlauf stieg die Zeit für MQL-Feldpfade in Arrays von 0,0688 auf 0,0721 ms. Daraufhin wurde der doppelte Feldzugriff auch bei Dokumenten innerhalb der Array-Traversierung entfernt. Die drei JVM-Mediane für diese Array-Kontrolle lagen vorher zwischen 0,0638 und 0,0703 ms und nachher zwischen 0,0531 und 0,0606 ms. Für sehr kleine Gruppierungsmengen lagen die Laufzeiten beider Stände innerhalb der Streuung.

Bei den breiten Monitoringfenstern reduzierte die erste Filteränderung die Laufzeit, erhöhte die Allokation aber von 127.600 auf 195.312 Byte je Durchlauf. Die endgültige Fassung sortiert die bereits gefüllte Trefferliste an Ort und Stelle. Für dieselbe Arbeitslast wurden jetzt 132.016 Byte gemessen, 4.416 Byte mehr als im Ausgangsstand. Bei den acht breiten Rex-Programmen kostete die Menge der reservierten Projektionsnamen zusätzlich 66.112 Byte pro Durchlauf. [Monitoring-Zwischenmessung](interim-monitoring.csv)

Für die Hauptreihe wurde der MQL-Planausdruck an die Form des Übersetzers angepasst. Der erste Lauf verwendete vereinfachte Eingabereferenzen. Die Hauptreihe hasht Feldvergleiche mit einem aus zwei Textliteralen aufgebauten ARRAY-Pfad und einem ganzzahligen Vergleichsliteral. Vor der Hauptreihe wurde auch die Auswahl der Sekundengrammatik im Intervallparser präzisiert. Dadurch blieben die Fehlerdiagnosen selbst für ungültige Qualifizierer beim direkten Aufruf gleich. [Vorablauf](pilot.csv) · [Nachmessung der MQL-Pfade einschließlich kleiner Routingkontrolle](interim.csv)

## Ursachen und Änderungen

1. **Fremdschlüssel einer Tabelle.** Der relationale Katalog hatte bereits einen Index nach Tabellen-ID. Beim Abruf aller Fremdschlüssel einer Tabelle durchlief er trotzdem sämtliche Schlüssel des Snapshots. Die Abfrage liest jetzt die Liste aus dem Index und gibt wie bisher ein unveränderliches Ergebnis in derselben Reihenfolge zurück. Gemessen wurden 256 Tabellen mit insgesamt 1.024 Fremdschlüsseln. [LogicalRelSnapshotImpl.java](../../../core/src/main/java/org/polypheny/db/catalog/snapshot/impl/LogicalRelSnapshotImpl.java)
2. **Sortierung von Gruppierungsmengen.** Der Planer verglich die gesetzten Bits zweier Mengen einzeln. `ImmutableBitSet.compareTo` überspringt identische 64-Bit-Wörter und ermittelt im ersten abweichenden Wort die nächste gesetzte Position. Die lexikografische Ordnung einschließlich echter Präfixe bleibt erhalten. Der Benchmark verwendet den Gruppierungsmengen-Komparator des Planers, der zusätzlich Teilmengen berücksichtigt. [ImmutableBitSet.java](../../../core/src/main/java/org/polypheny/db/util/ImmutableBitSet.java)
3. **Routing über mehrere Platzierungen.** Für die Ausgabeprojektion verglich der Router jede Spalte mit allen bisher gefundenen Spalten. Eine nach Spalten-ID sortierte Map führt mehrfach gespeicherte Spalten zusammen. Bei einer Replik bleibt das zuerst besuchte Spaltenobjekt erhalten. Der Test prüft die Objektidentität jeder ausgewählten Spalte und die Reihenfolge der Ausgabe. [ColumnDistribution.java](../../../core/src/main/java/org/polypheny/db/routing/ColumnDistribution.java)
4. **Fehlende Feldnamen im Rex-Programm.** Jeder Vorschlag für einen neuen Namen löste eine lineare Suche in allen Projektionen aus. Der Builder ermittelt bei Bedarf einmal die Menge reservierter Namen und vergibt die übrigen fortlaufend. Auch explizite Namen, die im Programm erst später stehen, bleiben reserviert. [RexProgramBuilder.java](../../../core/src/main/java/org/polypheny/db/rex/RexProgramBuilder.java)
5. **Zeitfenster im Monitoring.** Abfragen nach Punkten vor oder nach einem Zeitpunkt sortierten zuerst den gesamten Bestand. Das In-Memory-Repository sammelt die Treffer in einer Liste, sortiert sie dort in absteigender Zeitfolge und gibt sie als unveränderliche Liste zurück. Im Hauptfall sind das zweimal 64 Treffer aus 4.096 Punkten. Der Kontrollfall zeigt den Aufwand bei breiten Zeitfenstern. [InMemoryRepository.java](../../../plugins/inmemory-monitoring/src/main/java/org/polypheny/db/monitoring/InMemoryRepository.java)
6. **Dokumente als Text.** Die Textdarstellung, die unter anderem in Dokumentliteralen des Planers vorkommt, erzeugte je Feld einen Formatter und eine Zwischenzeichenkette. Ein gemeinsamer `StringBuilder` schreibt Feldnamen, Werte und Trennzeichen in Ausgabereihenfolge. Für Werttypen mit benutzerdefinierter Java-Formatierung wird weiterhin ihr Formatter verwendet. Der Test vergleicht den vollständigen Text samt Schachtelung. [PolyDocument.java](../../../core/src/main/java/org/polypheny/db/type/entity/document/PolyDocument.java)
7. **Feldpfade in MQL-Filtern.** Reine Dokumentpfade legten auch bei einem einzigen Ergebnis eine Kandidatenliste an und schlugen vorhandene Felder mit `containsKey` und `get` doppelt nach. Jetzt kann die Laufzeit dem Pfad direkt folgen. Bei einem Null-Rückgabewert prüft sie weiterhin, ob das Feld vorhanden ist. Bei Arrays bleiben mehrere mögliche Treffer und der Unterschied zwischen numerischen Feldnamen und Arraypositionen erhalten. [MqlFunctions.java](../../../core/src/main/java/org/polypheny/db/functions/MqlFunctions.java)
8. **Duplikate in Cypher-UNION.** Der Gleichheitsvergleich und der Hash für eine Ergebniszeile erzeugten jeweils eine Liste normalisierter Spaltenschlüssel. Die Laufzeit vergleicht und hasht die Spalten jetzt direkt mit der bestehenden Normalisierung, auch für verschiedene numerische Typen, NULL und verschachtelte Werte. Der Hash folgt weiter dem bisherigen Listen-Hash. [CypherFunctions.java](../../../core/src/main/java/org/polypheny/db/functions/CypherFunctions.java)
9. **SQL-Intervallliterale.** Die Validierung kompilierte das reguläre Muster für jedes Literal neu. Bei ganzen Sekunden versuchte sie zusätzlich zunächst die Grammatik für Sekundenbruchteile. Der Validator verwendet jetzt vorbereitete Muster für die unterstützten Präzisionen 1 bis 9 und wählt die Sekundengrammatik anhand des Dezimalpunkts. Für Präzisionen außerhalb dieses Bereichs erzeugt er das angeforderte Muster bei Bedarf. Der einmalige Aufbau der vorbereiteten Muster liegt vor der Zeitmessung. Der Lastfall prüft alle zurückgegebenen Zeitfelder, das Vorzeichen und die Millisekunden. [SqlIntervalQualifier.java](../../../plugins/sql-language/src/main/java/org/polypheny/db/sql/language/SqlIntervalQualifier.java)
10. **Hash von MQL-Planausdrücken.** Bei jedem Hashaufruf erzeugte der Planer einen Stream, einen Dezimalstring pro Operanden-Hash und eine zusammengefügte Zwischenzeichenkette. Er schreibt die Hashzahlen jetzt direkt in einen gemeinsamen `StringBuilder`. Operatorname, Kommata und Klammern bleiben Teil derselben Darstellung. Der Benchmark prüft jeden einzelnen Hash anhand des ursprünglichen Formats. Der Operatortext enthält eine JVM-lokale Objektkennung, daher dient die Zahl der erfolgreichen Einzelprüfungen als vergleichbare Prüfsumme. [RexCall.java](../../../core/src/main/java/org/polypheny/db/rex/RexCall.java)

## Ergebnisprüfung

362 Tests bestanden. In der vollständigen Core-Suite bestanden 273 Tests, im In-Memory-Monitoring 19. Dazu kamen 19 SQL- und Volcano-Planertests, 22 DBMS-Tests für Katalog, Planung und Cypher sowie 29 MQL-Integrationstests mit HSQLDB. Zwei Core-Tests und ein DBMS-Test waren übersprungen.

Die Regressionstests prüfen unter anderem die lexikografische Ordnung an den 64-Bit-Grenzen, freie Projektionsnamen bei wiederverwendeten Buildern, das exakte MQL-Hashformat, die Identität replizierter Spalten und die Zeitgrenzen im Monitoring mit Nanosekundenpräzision. Der Vergleich mit Runde vier ergab für **12.945 SQL-Intervallfälle** identische Ergebnisarrays und Fehlerdiagnosen. Darin enthalten sind alle 13 SQL-Intervallqualifizierer und direkte Aufrufe mit unzulässigen Präzisionen. Bei 1.232 Monitoringfenstern stimmten 153.750 Elemente einschließlich der Reihenfolge bei gleichen Zeitstempeln überein. Hinzu kamen 4.758 verglichene MQL-Dokumentpfade, 256 Dokumentformatierungen und 2.028 Eingabezeilen für Cypher-UNION. Bei UNION stimmten auch die konkreten ausgegebenen Zeilen und ihre Reihenfolge überein. [Bitmengen](../../../core/src/test/java/org/polypheny/db/util/ImmutableBitSetTest.java) · [Routing](../../../core/src/test/java/org/polypheny/db/routing/ColumnDistributionTest.java) · [Monitoringfenster](../../../plugins/inmemory-monitoring/src/test/java/org/polypheny/db/monitoring/InMemoryRepositoryWindowTest.java) · [SQL-Präzisionen](../../../plugins/sql-language/src/test/java/org/polypheny/db/sql/language/parser/SqlParserTest.java)

## Messverfahren und Reproduktion

Der Ausgangsstand enthält die 35 Änderungen aus den ersten vier Runden. Basis ist Commit `5bcebefff1affb4c6913830d5f7035bdb988b6ef` mit dem gemessenen Git-Baum `e204a62dc98cd70b70a6441d86e39fdf3fcbf815`. Die zehn neuen Fälle wurden anhand von wiederholten Durchläufen über wachsende Datenmengen und wiederholt angelegten Objekten in regulären Aufrufpfaden ausgewählt. Die Bedeutung für eine Installation hängt von ihrem Abfragemix, ihren Daten und ihrer Kataloggröße ab.

Die Operatoren liefen seriell unter macOS 27.2 auf arm64 mit Temurin 17.0.16+8 und 512 MiB festem Java-Heap. Beide Stände führten identische Arbeitslasten aus. Nach mindestens vier Aufwärmdurchläufen und mindestens 500 ms Aufwärmzeit maß jede JVM sieben Durchläufe. In der Hauptreihe starteten drei frische JVM-Paare pro Arbeitslast mit abwechselnder Reihenfolge. Die Tabellen nennen den Median der drei JVM-Mediane. „Heap“ ist die pro Durchlauf vom ausführenden Thread allozierte Menge in dezimalen MB. Die Zeitmessung schließt die Ergebnisprüfung ein. Die Einzelvergleiche liefen für jede der zehn Änderungen in einem weiteren JVM-Paar. Nur die zugehörige kompilierte Klasse samt inneren Klassen wurde auf den Klassenpfad des Ausgangsstands gesetzt. [Hauptreihe](samples.csv) · [Einzelvergleiche](single-change.csv) · [Zuordnung der Klassen](../isolate.py)

Aus dem geänderten Checkout mit JDK 17 in `JAVA_HOME`, Python 3 und den Projektabhängigkeiten lassen sich die Hauptreihe und die Einzelvergleiche wiederholen. Die Option `--round-five` wählt die zehn Hauptfälle. Der folgende Aufruf erfasst auch die vier Kontrollfälle.

```sh
basis=$(mktemp -d)
git archive 5bcebefff1affb4c6913830d5f7035bdb988b6ef | tar -x -C "$basis"
kandidat=$(mktemp -d)
git archive a0bef342f9215249af2ae98bd746797e62089f81 | tar -x -C "$kandidat"
python3 "$kandidat/tools/performance/compare.py" "$basis" "$kandidat" /tmp/polypheny-runde5.csv --cases \
    sql-interval unnamed-projects grouping-order mql-call-hash match-fields distinct-rows \
    document-text foreign-keys route-columns monitoring-window small-group-order array-match \
    broad-window small-route
python3 "$kandidat/tools/performance/isolate.py" "$basis" "$kandidat" /tmp/polypheny-runde5-einzeln.csv --round-five
```

Für den JDBC-Vergleich in beiden Checkouts jeweils mit `./gradlew -PwithoutpullingUi=true :dbms:shadowJar` das vollständige DBMS-JAR bauen. Pro Lauf einen frischen Server mit eigenem Arbeitsverzeichnis und `POLYPHENY_HOME` starten. Die folgenden Befehle verwenden absolute Pfade zum jeweils zu messenden Server-JAR, zum JDBC-Treiber 3.1 und zum geänderten Checkout. Den Client aus einem zweiten Terminal starten, sobald der Server Abfragen annimmt. [JDBC-Client](../jdbc/IntervalJdbc.java)

```sh
# Server
export POLYPHENY_HOME=$(mktemp -d)
java -Xms256m -Xmx1g -Djava.awt.headless=true -jar "$SERVER_JAR" \
    -mode TEST -daemon -memoryCatalog -noAutoDocker -defaultStore hsqldb

# Client
client=$(mktemp -d)
javac -cp "$JDBC_JAR" -d "$client" "$CHECKOUT/tools/performance/jdbc/IntervalJdbc.java"
java -Xmx256m -cp "$client:$JDBC_JAR" IntervalJdbc
```
