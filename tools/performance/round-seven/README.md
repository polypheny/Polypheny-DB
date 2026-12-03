# Polypheny-DB · siebte Performance-Runde

Am 2. und 3. Dezember 2026 wurden zehn weitere Engpässe gegen den vollständigen Stand nach Runde sechs gemessen. Alle 55 bisherigen Verbesserungen sind in der Ausgangsbasis enthalten. Die neue Runde umfasst die Metadaten des Abfrageplaners, SQL-, MQL- und Cypher-Operationen, RANGE-Partitionierung und den File-Adapter. [Alle Runden](../README.md) · [Vorherige Runde](../round-six/README.md)

## Wirkung je Maßnahme

„Gesamt“ vergleicht den gemeinsamen Endstand mit dem Ausgangsstand. „Einzeln“ vergleicht denselben Ausgangsstand mit ausschließlich der jeweils genannten Codeänderung. Beide Faktoren entsprechen der Zeit vorher geteilt durch die Zeit nachher. Die Heap-Spalte gibt die vom ausführenden Thread pro Arbeitsdurchlauf allozierten Bytes an. [Hauptreihe](samples.csv) · [Einzelmessungen](single-change.csv)

| Arbeitsumfang je Durchlauf | Vorher (ms) | Nachher (ms) | Gesamt | Einzeln | Heap vorher → nachher (Byte) |
|---|---:|---:|---:|---:|---:|
| 32 SQL-Projektionen mit je 48 qualifizierten Spalten und Aliasen schreiben | 0,540 | 0,169 | 3,20× | 2,79× | 4.723.200 → 393.728 |
| 16-mal die Sortierung von 256 VALUES-Zeilen mit je 16 Feldern ableiten | 3,663 | 0,422 | 8,68× | 9,59× | 189.952 → 69.888 |
| 16-mal die Eindeutigkeit einer Spalte in 2.048 VALUES-Zeilen prüfen | 0,803 | 0,552 | 1,45× | 1,65× | 3.674.432 → 2.526.112 |
| Acht Herkunftsausdrücke mit jeweils 81 Quellenkombinationen ableiten | 0,235 | 0,173 | 1,36× | 1,31× | 957.440 → 509.632 |
| 1.296 Produktzeilen aus vier einspaltigen Teillisten mit Ordinalität bilden | 0,175 | 0,060 | 2,91× | 2,57× | 423.592 → 216.040 |
| Aus 64 MQL-Dokumenten mit je 48 Feldern jeweils zwölf Felder ausschließen | 0,480 | 0,067 | 7,19× | 7,02× | 3.002.368 → 321.536 |
| 2.048 kurze Cypher-Bereiche mit drei bis sieben Ganzzahlen erzeugen | 0,164 | 0,114 | 1,43× | 1,23× | 1.435.016 → 877.960 |
| 512 inklusive RANGE-Partitionen normalisieren und auf Überschneidungen prüfen | 1,391 | 0,246 | 5,64× | 5,69× | 213.032 → 189.704 |
| Acht File-Projektionen mit je 192 benannten Feldern auf 256 Spalten abbilden | 0,879 | 0,047 | 18,61× | 21,44× | 3.295.360 → 215.808 |
| 8.192 File-Zeilen mit Vergleich und NULL-Prüfung filtern | 0,450 | 0,117 | 3,85× | 3,84× | 3.125.544 → 0 |

## Wirkung bei vollständigen JDBC-Abfragen

Vier aufeinanderfolgende SELECT-Abfragen mit je 48 projizierten Spalten dauerten **42,93 ms vorher und 42,66 ms nachher**. Das entspricht **0,63 % weniger Zeit** im Median der vier Servermediane. Drei der vier Serverpaare waren schneller. Die Änderungen pro Paar reichten von 6,80 % weniger bis 3,96 % mehr Zeit. Diese Streuung ist deutlich größer als der Unterschied der Mediane.

| Frisches Serverpaar | Vorher (ms) | Nachher (ms) | Änderung der Zeit |
|---|---:|---:|---:|
| 1 | 45,524 | 44,365 | −2,55 % |
| 2 | 41,990 | 43,652 | +3,96 % |
| 3 | 43,493 | 40,536 | −6,80 % |
| 4 | 42,377 | 41,674 | −1,66 % |

Client und Server liefen auf localhost im selben Linux/arm64-Container mit Temurin 17.0.21+9, HSQLDB als Standardadapter und Polypheny-JDBC-Treiber 3.1. Die Tabelle enthielt eine Zeile mit 48 unterschiedlichen Integerwerten. Alle 44 SELECTs pro Server variierten Spaltenreihenfolge und Aliase. Pro Server gingen 16 Abfragen der Zeitmessung voraus. Danach maß der Client sieben Vierergruppen einschließlich Ergebnisprüfung. Für die acht Server ergaben sich 224 gemessene Abfragen mit 10.752 einzeln überprüften Werten. Startreihenfolge der vier Serverpaare war vorher/nachher, nachher/vorher, vorher/nachher und nachher/vorher. [Rohmessungen](jdbc.csv) · [Client](../jdbc/IdentifierJdbc.java)

Ein separater Lauf mit Methodenzählern bestätigte für beide Stände genau 2.744 Aufrufe von `quoteIdentifier(String)` während der 28 gemessenen Abfragen, also 98 pro SELECT. Der Zähler für die StringBuilder-Überladung stand auf null. Der Zähler wurde unmittelbar vor der 17. Abfrage aktiviert und nach der 44. gestoppt. Beide instrumentierten Server lieferten dieselben sieben Ergebnisprüfsummen wie die Zeitmessung. In die Laufzeittabelle gingen ausschließlich die acht Server ohne Instrumentierung ein. Die JDBC-Zeit enthält auch die übrige Planung, Adapterausführung, Übertragung und Ergebnisprüfung. Der isolierte Operatorvergleich misst den Beitrag der Bezeichnerverarbeitung an der SQL-Erzeugung. [Methodenzähler](jdbc-method-counts.csv)

## Änderungen und Arbeitslasten

1. **SQL-Bezeichner.** Beim Schreiben von Namen in Anführungszeichen, Backticks oder eckigen Klammern ersetzt der Dialekt eingebettete Endzeichen direkt. Bisher kompilierte er für jeden Namen einen regulären Ausdruck. Benutzerdefinierte Trennzeichen behalten ihre bisherigen Ersetzungsregeln. Im Benchmark enthält jede achte Spaltenbezeichnung ein zu verdoppelndes Anführungszeichen. Beide öffentlichen Ausgabevarianten und die vollständige Ausgabezeichenfolge werden geprüft. [SqlDialect](../../../plugins/sql-language/src/main/java/org/polypheny/db/sql/language/SqlDialect.java) · [Arbeitslast](SqlSeven.java)
2. **Sortierordnung von VALUES.** Beim Erweitern eines Sortierschlüssels vergleicht der Planer nur benachbarte Zeilen, die auf dem bereits akzeptierten Präfix gleich sind. Zwei wiederverwendete Bitsets halten diese Positionen fest. Nach einem verworfenen Kandidaten beginnt die Prüfung der nächsten Spalte mit den zuvor ermittelten Gleichständen. Die Gegenprobe verwendet Daten, bei denen bereits das erste Zeilenpaar die aufsteigende Ordnung verletzt. [AlgMdCollation](../../../core/src/main/java/org/polypheny/db/algebra/metadata/AlgMdCollation.java)
3. **Eindeutigkeit von VALUES-Spalten.** Ein einspaltiger Schlüssel gelangt als Wert direkt in die Menge der gesehenen Schlüssel. Die Erstellung einer Schlüsselliste je Tupel entfällt. Der NULL-Platzhalter und die bisherigen Regeln für leere und mehrspaltige Schlüssel sind im Vergleich enthalten. [AlgMdColumnUniqueness](../../../core/src/main/java/org/polypheny/db/algebra/metadata/AlgMdColumnUniqueness.java)
4. **Herkunft von Ausdrücken.** Der Planer kopiert und zerlegt den Ausgangsausdruck einmal, sobald die erste vollständige Kombination von Quellen erreicht ist. Alle Kombinationen schreiben in dieselbe Ergebnismenge. Im Benchmark haben vier Eingabefelder je drei mögliche Quellen, also 81 Kombinationen. Die Zahl der fachlich erforderlichen Kombinationen bleibt der bestimmende Kostenfaktor. [AlgMdExpressionLineage](../../../core/src/main/java/org/polypheny/db/algebra/metadata/AlgMdExpressionLineage.java) · [Planer-Arbeitslasten](PlannerSeven.java)
5. **SQL-Produktzeilen.** Aus vier Eingaben mit je sechs Alternativen entstehen 1.296 Zeilen. Der Enumerator übernimmt bis zu vier Felder direkt. Breitere Teile kopiert er blockweise über einen bei Bedarf angelegten, wiederverwendeten Array-Puffer. Jede ausgegebene Zeile besitzt weiterhin ihre eigene veränderbare Ergebnisliste und ihre korrekte Ordinalzahl. [ProductPolyListEnumerator](../../../core/src/main/java/org/polypheny/db/functions/util/ProductPolyListEnumerator.java)
6. **MQL-Feldausschlüsse.** Beim ersten vorhandenen auszuschließenden Feld entsteht eine Arbeitskopie des Dokuments. Weitere flache Ausschlüsse verwenden diese Kopie weiter. Damit entfallen im Hauptfall elf wiederholte Dokumentkopien pro Eingabe. Gemischte Pfade, ursprüngliche Feldreihenfolge und unveränderte Eingabedokumente werden geprüft. [MqlFunctions](../../../core/src/main/java/org/polypheny/db/functions/MqlFunctions.java)
7. **Cypher-Bereiche.** Die Länge von `range()` ergibt sich aus der als vorzeichenloser 64-Bit-Wert interpretierten Distanz und Schrittweite. Das bildet sogar die Distanz vom kleinsten bis zum größten LONG ab und spart die BigInteger-Objekte der bisherigen Berechnung. Die Prüfung der maximalen Ergebnisgröße erfolgt vor der Materialisierung. [CypherFunctions](../../../core/src/main/java/org/polypheny/db/functions/CypherFunctions.java) · [Laufzeit-Arbeitslasten](RuntimeSeven.java)
8. **RANGE-Partitionierung.** Der Validator parst jede Grenze einmal und sortiert die Intervalle nach ihrer Untergrenze. Ein Durchlauf identifiziert Konflikte. Falls mehrere Bereiche überlappen, wird das erste Paar in Deklarationsreihenfolge gemeldet. Auch dafür genügt mit der Sortierung O(n log n). Der Hauptfall verwendet 512 gültige Bereiche in permutierter Reihenfolge, jede zweite Definition mit vertauschten Grenzen. [RangePartitionManager](../../../dbms/src/main/java/org/polypheny/db/partition/RangePartitionManager.java)
9. **Spaltenzuordnung im File-Adapter.** Für eine benannte Mehrspaltenprojektion baut der Adapter eine Zuordnung von Spaltenname zu erster Position auf. Bisher kopierte und durchsuchte er für jedes ausgewählte Feld die komplette Namensliste. Der Ausdrucksgenerator verwendet die bereits ermittelte Zuordnung innerhalb desselben Aufrufs erneut. Gemessen wird die Auflösung von jeweils 192 Ausgabefeldern auf 256 physische Spalten. [FileAlg](../../../plugins/file-adapter/src/main/java/org/polypheny/db/adapter/file/FileAlg.java)
10. **Zeilenfilter im File-Adapter.** Der Adapter liest die ein oder zwei benötigten Operanden direkt. Die temporäre Werteliste je Prädikat und Zeile entfällt. Der Benchmark kombiniert einen Vergleich mit einer NULL-Prüfung und prüft das Ergebnis jeder einzelnen Zeile. [Condition](../../../plugins/file-adapter/src/main/java/org/polypheny/db/adapter/file/Condition.java) · [Speicher-Arbeitslasten](StorageSeven.java)

## Kontrollen und Zwischenmessungen

| Kontrolllast je Durchlauf | Vorher (ms) | Nachher (ms) | Faktor | Heap vorher → nachher (Byte) |
|---|---:|---:|---:|---:|
| 32 SQL-Projektionen mit je zwei qualifizierten Spalten schreiben | 0,038 | 0,011 | 3,45× | 248.320 → 27.392 |
| 16 Sortierprüfungen auf durchgehend absteigenden VALUES-Daten | 0,0029 | 0,0013 | 2,30× | 19.328 → 1.536 |
| 1.296 Produktzeilen aus vier Teillisten mit je zwölf Feldern | 0,168 | 0,169 | 0,99× | 1.087.648 → 672.488 |
| Verschachtelter und direkter Ausschluss in 256 MQL-Dokumenten | 0,065 | 0,054 | 1,21× | 346.112 → 264.192 |
| 32 Cypher-Bereiche mit 512 bis 516 Werten | 0,103 | 0,106 | 0,98× | 1.089.136 → 1.075.312 |
| Vier RANGE-Partitionen normalisieren und validieren | 0,0077 | 0,0021 | 3,68× | 1.704 → 1.560 |
| 16 Prüfungen zusammengesetzter Schlüssel auf 2.048 VALUES-Zeilen | 2,085 | 2,037 | 1,02× | 5.572.672 → 5.572.544 |

Der Pilot sparte bei schmalen Produktzeilen zwei Drittel der Zeit. Bei breiten Produktzeilen (49 Ausgabefelder einschließlich Ordinalzahl) war die erste Fassung dagegen rund 21 % langsamer. Nach Umstellung auf wiederverwendbare Puffer ergab die Zwischenmessung für diesen Fall 0,171 auf 0,166 ms. In der Hauptreihe waren es 0,168 auf 0,169 ms, bei 38 % weniger Allokation. Für schmale Zeilen blieb der Faktor von rund 2,9 erhalten. [Pilot](pilot.csv) · [Zwischenreihe](interim.csv) · [Hauptreihe](samples.csv)

Bei langen Cypher-Bereichen dominierte die Materialisierung. Trotz etwas geringerer Allokation erhöhte sich der Zeitmedian von 0,103 auf 0,106 ms. Bei zusammengesetzten VALUES-Schlüsseln lagen Laufzeit und Allokation nahe am Ausgangsstand. In der Zwischenreihe wurden außerdem die überarbeitete Diagnose für überlappende RANGE-Partitionen und die verzögerte Kopie für die Herkunftsanalyse erneut gemessen. Die zugehörigen Hauptfälle blieben schneller als ihre Ausgangsbasis. [Kontrollmessungen](samples.csv) · [Zwischenmessungen](interim.csv)

## Messverfahren und Nachvollziehbarkeit

Basis ist Commit `e37617be1b0bc16aebfa138257c84fabe3eefd12` mit dem gemessenen Git-Baum `0a146672a8c310f650a77f9591e4adac318ff399`. Ausgewählt wurden neue Fälle mit wiederholtem Kopieren, Suchen oder Berechnen entlang regulärer Ausführungspfade. Für eine Rangfolge nach Produktionslast fehlen Abfragehäufigkeiten und Datenverteilungen.

Die Operatoren liefen seriell unter macOS 27.2 auf arm64 mit Temurin 17.0.16+8 und 512 MiB festem Java-Heap. Jede JVM wärmte mindestens vier Durchläufe und mindestens 500 ms auf und maß anschließend sieben Arbeitsdurchläufe. Der Pilot verwendete je ein JVM-Paar. Nach den Überarbeitungen folgte eine Zwischenreihe mit zwei Paaren für sechs Haupt- und Kontrollfälle. Die Hauptreihe startete für jeden der 17 Fälle drei frische JVM-Paare in wechselnder Vorher-/Nachher-Reihenfolge. Die Tabellen nennen den Median der JVM-Mediane. Jede Arbeitslast prüft Ergebnisse. Der Vergleichstreiber prüft zusätzlich die Prüfsummen über Varianten und JVMs. Die Heap-Angaben erfassen Allokationen des ausführenden Threads im Messfenster. Für die isolierte Zuordnung lief jede der zehn Änderungen in einem weiteren JVM-Paar. Der Klassenpfad des Ausgangsstands enthielt dafür ausschließlich die kompilierte neue Klasse mit ihren inneren Klassen als Ersatz. [Vergleichstreiber](../compare.py) · [Klassen der Einzelvergleiche](../isolate.py)

**Tests.** Von 459 Testfällen wurden 456 erfolgreich ausgeführt und drei übersprungen. Die vollständigen Core- und File-Adapter-Suites umfassten 288 und acht Fälle. Dazu kamen 119 ausgewählte SQL-, 25 DBMS- und 19 MQL-Integrationstests. Zusätzliche Differenzprüfungen verglichen auf beiden Ständen jeweils 540 VALUES-Sortierableitungen und 63.656 Eindeutigkeitsurteile mit unabhängigen Referenzen. Bei 16.000 Cypher-Bereichen stimmten Ergebnis oder erwarteter Fehler mit einer BigInteger-Referenz überein. Alle zehn betroffenen Klassengruppen der beiden JDBC-Distributionen wurden per SHA-256 gegen ihre jeweiligen Build-Ausgaben geprüft, einschließlich der eingebetteten SQL- und File-Plugins. [VALUES-Metadaten](../../../core/src/test/java/org/polypheny/db/algebra/metadata/ValuesMetadataTest.java) · [Partitionsdiagnosen](../../../dbms/src/test/java/org/polypheny/db/partition/RangePartitionSetupTest.java) · [File-Adapter](../../../plugins/file-adapter/src/test/java/org/polypheny/db/adapter/file/FileConditionProjectionTest.java) · [SQL-Bezeichner](../../../plugins/sql-language/src/test/java/org/polypheny/db/sql/language/SqlDialectIdentifierTest.java)

### Reproduktion

Aus dem geänderten Checkout mit JDK 17 in `JAVA_HOME`, Python 3 und den Projektabhängigkeiten. Die Option `--round-seven` misst die zehn Hauptfälle. Der folgende Aufruf erfasst auch die sieben Kontrollfälle.

```sh
basis=$(mktemp -d)
git archive e37617be1b0bc16aebfa138257c84fabe3eefd12 | tar -x -C "$basis"
kandidat=$(mktemp -d)
git archive 3a2bd546c1ae388bac2d7f0b19d25053fa8b22f9 | tar -x -C "$kandidat"
python3 "$kandidat/tools/performance/compare.py" "$basis" "$kandidat" /tmp/polypheny-runde7.csv --cases \
    quoted-identifiers values-ordering values-unique expression-lineage product-rows \
    exclude-fields integer-ranges range-qualifiers file-column-mapping file-predicate \
    small-projection unordered-values wide-product-rows nested-exclusions long-ranges \
    small-range composite-values
python3 "$kandidat/tools/performance/isolate.py" "$basis" "$kandidat" /tmp/polypheny-runde7-einzeln.csv --round-seven
```

Für den JDBC-Vergleich in beiden Checkouts mit `./gradlew -PwithoutpullingUi=true :dbms:shadowJar` jeweils das Distributions-JAR bauen. Pro Lauf ein frisches Arbeitsverzeichnis und `POLYPHENY_HOME` verwenden. Den Client aus einem zweiten Terminal starten, sobald der Server Abfragen annimmt. Tabellenaufbau, Befüllen und Aufräumen liegen außerhalb der Zeitmessung. [JDBC-Client](../jdbc/IdentifierJdbc.java)

```sh
# Server
export POLYPHENY_HOME=$(mktemp -d)
java -Xms256m -Xmx1g -Djava.awt.headless=true -jar "$SERVER_JAR" \
    -mode TEST -daemon -memoryCatalog -noAutoDocker -defaultStore hsqldb

# Client mit absolutem Pfad zu Checkout und Polypheny-JDBC-Treiber 3.1
mkdir -p jdbc-classes
javac -d jdbc-classes "$CHECKOUT/tools/performance/jdbc/IdentifierJdbc.java"
java -Xmx256m -cp "jdbc-classes:$JDBC_JAR" IdentifierJdbc
```
