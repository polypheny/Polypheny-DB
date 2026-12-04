# Polypheny-DB · sechste Performance-Runde

Zehn weitere Änderungen wurden am 2. Dezember 2026 gegen den vollständigen Stand nach Runde fünf mit seinen 45 bisherigen Verbesserungen gemessen. Die Messreihen erfassen, was jede Maßnahme bei ihrem Operator bewirkt und wie sich der gemeinsame Stand bei einem vollständigen JDBC-Tabellenscan verhält. [Übersicht](../README.md) · [Vorherige Runde](../round-five/README.md)

## Wirkung je Maßnahme

„Gesamt“ ist die Laufzeit des Ausgangsstands geteilt durch die Laufzeit des Stands mit allen zehn Änderungen. „Einzeln“ vergleicht den Ausgangsstand mit derselben Version, in der nur die Klassen der jeweiligen Änderung ersetzt sind. Die Heap-Spalte gibt die vom ausführenden Thread pro Arbeitsdurchlauf allozierten Bytes an.

| Arbeit je Durchlauf | Vorher (ms) | Nachher (ms) | Gesamt | Einzeln | Heap vorher → nachher (Byte) |
|---|---:|---:|---:|---:|---:|
| Prism-Ergebnis mit 4.096 Zeilen und neun Spalten aufbauen und binär schreiben | 0,924 | 0,645 | 1,43× | 1,24× | 2.781.704 → 2.109.832 |
| 32-mal einen Rex-Ausdruck mit 17 gemeinsam referenzierten Additionen expandieren | 1,495 | 0,016 | 92,93× | 103,76× | 9.631.232 → 65.024 |
| 16 Ergebnistypen mit 192 Spalten aus 512 Gruppierungsmengen ableiten | 0,858 | 0,107 | 8,00× | 8,82× | 348.416 → 348.928 |
| 4.096 Sortiermerkmale mit je 16 Schlüsseln kanonisieren | 0,701 | 0,035 | 19,99× | 19,17× | 2.097.152 → 0 |
| 128 frühe Treffer in je 16 KiB Binärdaten mit SQL POSITION suchen | 0,079 | 0,0078 | 10,19× | 9,55× | 2.105.344 → 3.072 |
| 1.024 MQL-Werte mit demselben regulären Ausdruck prüfen | 0,187 | 0,029 | 6,48× | 6,17× | 1.933.312 → 229.376 |
| 8.192 INTEGER-/BIGINT-Paare für Cypher vergleichen | 0,061 | 0,029 | 2,13× | 2,43× | 655.360 → 0 |
| 512 Collection-Namen in zwei Namensräumen mit je 512 Collections auflösen | 1,452 | 0,032 | 45,02× | 47,93× | 118.784 → 4.096 |
| 64-mal ein Kataloginventar mit 512 Graphen lesen | 0,080 | 0,030 | 2,64× | 3,04× | 265.728 → 0 |
| 4.096 Mitgliedschaftsprüfungen in 128 Batches auf einem nicht eindeutigen Hashindex | 0,493 | 0,245 | 2,01× | 2,11× | 737.280 → 577.536 |

## Wirkung am JDBC-Client

Der getestete Tabellenscan dauerte **18,26 ms vorher und 17,76 ms nachher**, gemessen vom Absetzen des SELECT bis zum Ende der clientseitigen Ergebniskontrolle. Das entspricht **2,77 % weniger Zeit** im Median der vier Servermediane. Drei Paare waren schneller, eines war langsamer. Die geringe Differenz und die Streuung erlauben keine verlässliche Prognose für andere Daten oder Installationen.

| Frisches Serverpaar | Vorher (ms) | Nachher (ms) | Änderung der Zeit |
|---|---:|---:|---:|
| 1 | 17,951 | 17,923 | −0,16 % |
| 2 | 19,731 | 17,409 | −11,77 % |
| 3 | 17,398 | 18,273 | +5,03 % |
| 4 | 18,570 | 17,588 | −5,29 % |

Jeder Server lief mit HSQLDB in einem eigenen Linux/arm64-Container ohne externes Netzwerk. Client und Server sprachen im Container über Prism auf localhost. Beide verwendeten Temurin 17.0.21+9, der Client den Polypheny-JDBC-Treiber 3.1. Der Scan las alle 4.096 Zeilen mit einer ID und acht nullable Boolean-Spalten. Der Client prüfte jede ID auf Eindeutigkeit und jedes Feld gegen den erwarteten Wert. Alle acht Server lieferten die Prüfsumme 55.039.334.400. Je Server gab es vier Aufwärm- und sieben Messdurchläufe. Das ergibt 56 gemessene Scans mit 229.376 geprüften Zeilen. Tabellenaufbau, Befüllen und Aufräumen lagen außerhalb der Messung. Die Zeiten betreffen den gemeinsamen Stand aller zehn Änderungen. Der separate Prism-Operatorvergleich ordnet den dortigen Effekt der Frame-Erzeugung zu. [JDBC-Rohdaten](jdbc.csv) · [JDBC-Client](../jdbc/FlagFrameJdbc.java)

## Was sich im Code geändert hat

1. **Prism-Ergebniszeilen.** Der Serializer reicht Zellen und Zeilen über größenbekannte Listenansichten an die Protobuf-Builder weiter. Diese können die Feldlisten passend dimensionieren. Die frühere Optimierung der einzelnen Boolean- und NULL-Werte ist in beiden Ständen enthalten. Der Test vergleicht die binäre Nachricht mit einem unabhängig erzeugten Referenzframe. [Frame-Aufbau](../../../plugins/prism-interface/src/main/java/org/polypheny/db/prisminterface/utils/PrismUtils.java) · [Zellserialisierung](../../../plugins/prism-interface/src/main/java/org/polypheny/db/prisminterface/utils/PolyValueSerializer.java)
2. **Lokale Rex-Ausdrücke.** Bei der Expansion eines Ausdrucks speichert der Visitor erreichte komplexe Teilausdrücke pro lokalem Index. Mehrere Verweise auf denselben Knoten teilen sich das Ergebnis. Der gemessene Plan hat zwei Eingangswerte und 17 Additionen mit gemeinsam genutzten Operanden. Nachfolgende Besucher können den logischen Ausdruck weiterhin mehrfach durchlaufen. [RexProgram](../../../core/src/main/java/org/polypheny/db/rex/RexProgram.java)
3. **SQL-Gruppierungsmengen.** Ein Schnitt der Bitmengen ermittelt alle gemeinsamen Gruppierungsschlüssel in einem Durchgang. Damit steht für die Typableitung fest, welche Ergebnisspalten durch eine Gruppierung NULL werden können. Im Hauptfall sind 183 der 192 Schlüssel in allen 512 Mengen enthalten. [Aggregate](../../../core/src/main/java/org/polypheny/db/algebra/core/Aggregate.java)
4. **Sortiermerkmale im Planer.** Zusammengesetzte Sortiermerkmale speichern den Hash ihrer unveränderlichen Standardfelder. Bei wiederholter Kanonisierung entfällt das Hashen der gesamten Feldfolge. Gemessen wurden 128 Merkmale, davon drei Viertel bereits kanonische Objekte und ein Viertel wertgleiche separate Objekte. Der erste Hash wächst weiterhin mit der Schlüsselzahl. Erweiterungen mit eigenen Feldklassen berechnen ihren Hash bei jedem Aufruf. [AlgCollationImpl](../../../core/src/main/java/org/polypheny/db/algebra/AlgCollationImpl.java)
5. **Binäres SQL POSITION.** Beide SQL-Überladungen durchsuchen die vorhandenen Byte-Arrays direkt. Bisher kopierten zwei ByteString-Konstruktoren die Suchfolge und den gesamten Binärwert. Bei frühen Treffern dominierte diese Kopie. Bei späten Treffern oder ausbleibendem Treffer fällt die eigentliche Suche stärker ins Gewicht. [SQL-Funktion](../../../core/src/main/java/org/polypheny/db/functions/Functions.java) · [Suchschleife](../../../core/src/main/java/org/polypheny/db/util/ByteString.java)
6. **MQL-Regexfilter.** Pro Ausführungsthread kann der letzte kompilierte reguläre Ausdruck mit denselben Optionen wiederverwendet werden. Das spart auch die Vorverarbeitung der Zeichenklassen. Der Cache hält maximal ein Muster bis 4.096 Zeichen pro Thread. Längere Muster sowie wechselnde Ausdrücke oder Optionen durchlaufen die Kompilierung. [MqlFunctions](../../../core/src/main/java/org/polypheny/db/functions/MqlFunctions.java)
7. **Numerische Cypher-Sortierung.** INTEGER und BIGINT lassen sich über ihre exakten 64-Bit-Werte vergleichen, einschließlich beider Grenzen. Bisher wurden dafür BigDecimal-Objekte erzeugt. Sobald DECIMAL oder ein Gleitkommatyp beteiligt ist, greift der allgemeine Vergleich mit seiner Behandlung von Unendlichkeit und NaN. [CypherFunctions](../../../core/src/main/java/org/polypheny/db/functions/CypherFunctions.java)
8. **Collection-Namen im Dokumentkatalog.** Der bereits beim Snapshot-Aufbau erzeugte exakte Namensindex war für die Namensauflösung ungenutzt. Der Snapshot baut den Index nun pro Namensraum auf und verwendet ihn bei der Suche. Namensräume mit exakter Schreibweise nutzen eine HashMap, die übrigen eine TreeMap mit dem Unicode-Vergleich von `String.CASE_INSENSITIVE_ORDER`. Bei mehreren passenden Schreibweisen zählt wie bisher der erste Treffer in der Collection-Reihenfolge. Der Benchmark enthält zu gleichen Teilen Treffer und Fehlschläge. [LogicalDocSnapshotImpl](../../../core/src/main/java/org/polypheny/db/catalog/snapshot/impl/LogicalDocSnapshotImpl.java)
9. **Graphinventar.** Beim Lesen aller Graphen liefert der Snapshot die unveränderliche Listenansicht der vorhandenen Map-Werte. Die vollständige Kopie entfällt. Der Test konsumiert jedes Element und prüft die Inventarreihenfolge. [LogicalGraphSnapshotImpl](../../../core/src/main/java/org/polypheny/db/catalog/snapshot/impl/LogicalGraphSnapshotImpl.java)
10. **Nicht eindeutiger Hashindex.** Die Sammelprüfung bestimmt die transaktionslokale Änderungsmap einmal pro Batch. Jeder Schlüssel wird einmal in dieser Map gesucht. Ein dort gefundener leerer Treffersatz verdeckt wie bisher den bestätigten Eintrag. Der Test mischt bestätigte Schlüssel und nach einer Barriere sichtbare Transaktionsänderungen. [CowMultiHashIndex](../../../core/src/main/java/org/polypheny/db/adapter/index/CowMultiHashIndex.java)

## Kontrollen und Zwischenmessung

Jede Zeile verwendet wieder drei frische JVM-Paare. Gerade bei kurzen Operationen ist der absolute Zeitunterschied entscheidend.

| Kontrolllast | Vorher (ms) | Nachher (ms) | Faktor | Heap vorher → nachher (Byte) |
|---|---:|---:|---:|---:|
| Prism mit 256 Zeilen und 129 Spalten | 0,522 | 0,548 | 0,95× | 566.280 → 391.048 |
| 16 einfache Gruppierungen mit vier Spalten | 0,0036 | 0,0033 | 1,09× | 10.496 → 10.496 |
| 128 späte oder ausbleibende Binärtreffer | 1,063 | 1,038 | 1,02× | 2.108.416 → 4.096 |
| 1.024 Prüfungen mit zwei abwechselnden MQL-Mustern | 0,190 | 0,200 | 0,95× | 1.937.408 → 1.937.408 |
| 8.192 Vergleiche mit DECIMAL auf einer Seite | 0,131 | 0,122 | 1,07× | 458.720 → 458.720 |
| 64 Inventare mit vier Graphen | 0,0024 | 0,0005 | 5,28× | 5.632 → 0 |
| 32 Expansionen mit jeweils einer Addition | 0,0006 | 0,0007 | 0,88× | 2.816 → 3.072 |
| Beide Dokumentkataloge mit insgesamt 1.024 Collections als Snapshot aufbauen | 0,086 | 0,086 | 0,99× | 228.232 → 162.496 |

Im ersten Versuch schrieb der Serializer die Werte einzeln in die Protobuf-Builder. Das half bei den neun Spalten des JDBC-Beispiels. Im breiten Kontrollfall mit 129 Spalten benötigte der so wachsende Builder jedoch 731.928 Byte gegenüber 566.280 Byte im Ausgangsstand. In der endgültigen Fassung sank die Allokation auf 391.048 Byte. Die breite Ausgabe dauerte in der Hauptreihe rund 5 % länger, während die Ausgabe mit neun Spalten sowohl Zeit als auch Heap sparte. Der Speichergewinn der endgültigen Fassung ist bei beiden Breiten messbar. [Pilot](pilot.csv) · [Hauptreihe](samples.csv)

Bei abwechselnden MQL-Mustern traf der Cache nie. Die gemessene Zeit stieg um rund 5 %, bei unveränderter Allokation. Die 32 einfachen Rex-Expansionen brauchten im Median 83 ns und 256 Byte mehr pro Durchlauf. Die achtfache Beschleunigung der komplexen Gruppierungen ging mit zusätzlichen 512 Byte pro Durchlauf einher. Der erstmalige Aufbau des Collection-Snapshots benötigte rund 0,086 ms auf beiden Ständen und rund 66 KB weniger Heap. Die Bedeutung dieser Unterschiede für eine Installation hängt von Abfrageform, Wiederverwendung und Kataloggröße ab. [Rohmessungen](samples.csv)

## Messverfahren und Nachvollziehbarkeit

Basis ist Commit `a0bef342f9215249af2ae98bd746797e62089f81` mit dem gemessenen Git-Baum `b4cebc5a828aa40683ada9f9ec93479f8cae2343`. Auswahlkriterien waren wiederholte Arbeit an echten Aufrufstellen, unnötige Kopien sowie der mit der Eingabegröße wachsende Aufwand. Es standen keine Produktions-Traces oder Gewichte für einen repräsentativen Abfragemix zur Verfügung.

Die Operatorvergleiche liefen seriell unter macOS 27.2 auf arm64 mit Temurin 17.0.16+8 und 512 MiB festem Heap. Jede JVM wärmte mindestens vier Durchläufe und mindestens 500 ms auf und maß anschließend sieben Arbeitsdurchläufe. Der Pilot verwendete ein JVM-Paar je Fall. In der Hauptreihe wechselte die Startreihenfolge zwischen den drei JVM-Paaren. Die Tabellen zeigen den Median der JVM-Mediane. Pro Fall wurden die Ergebnisse und die Übereinstimmung der Prüfsummen über Varianten und JVMs geprüft. Die Heap-Messung umfasst die Allokationen des ausführenden Threads. Sie schließt die beim Start angelegten Testdaten aus. Für den Einzelvergleich ersetzte ein zusätzlicher Klassenpfad ausschließlich die jeweils zugehörigen Klassen einschließlich ihrer inneren Klassen auf dem Ausgangsstand und maß ein weiteres JVM-Paar. [Einzelmessungen](single-change.csv) · [Klassenzuordnung](../isolate.py) · [Messprogramm](RoundSix.java)

**Funktionale Prüfung.** Gradle meldete 504 Testfälle, davon 501 erfolgreich und drei übersprungen. Die Core-Suite lief vollständig (284 Fälle), dazu 125 ausgewählte SQL-, 33 DBMS-, 41 Prism- und 21 MQL-Integrationstests. Die Regressionstests prüfen unter anderem Unicode-Groß-/Kleinschreibung und Reihenfolge im Katalog, Sichtbarkeit nach Barriere und Rollback, Regex-Optionen, numerische Randwerte, Metadaten und den Graph-Capability-Schalter im relationalen Prism-Frame. Für den JDBC-Lauf wurde außerdem der Bytecode aller zwölf betroffenen Hauptklassen samt inneren Klassen in beiden DBMS-Distributionen mit den jeweiligen kompilierten Klassendateien abgeglichen. [Katalogtests](../../../dbms/src/test/java/org/polypheny/db/catalog/LogicalSnapshotLookupTest.java) · [Indextests](../../../core/src/test/java/org/polypheny/db/adapter/index/CowMultiHashIndexTest.java) · [Regex-Tests](../../../core/src/test/java/org/polypheny/db/functions/MqlRegexPatternTest.java) · [Prism-Tests](../../../plugins/prism-interface/src/test/java/org/polypheny/db/prisminterface/PrismUtilsTest.java)

### Reproduktion

Aus dem geänderten Checkout mit JDK 17 in `JAVA_HOME`, Python 3 und den Projektabhängigkeiten. Die Option `--round-six` misst die zehn Hauptfälle. Der folgende Aufruf erfasst zusätzlich alle acht Kontrollen.

```sh
basis=$(mktemp -d)
git archive a0bef342f9215249af2ae98bd746797e62089f81 | tar -x -C "$basis"
kandidat=$(mktemp -d)
git archive e37617be1b0bc16aebfa138257c84fabe3eefd12 | tar -x -C "$kandidat"
python3 "$kandidat/tools/performance/compare.py" "$basis" "$kandidat" /tmp/polypheny-runde6.csv --cases \
    relational-frame shared-expressions group-nullability sort-traits binary-position \
    mongo-regex cypher-number-order collection-names graph-list index-membership \
    wide-frame single-group late-binary changing-regex decimal-order small-graph-list \
    short-expression build-collections
python3 "$kandidat/tools/performance/isolate.py" "$basis" "$kandidat" /tmp/polypheny-runde6-einzeln.csv --round-six
```

Für den JDBC-Vergleich in beiden Checkouts mit `./gradlew -PwithoutpullingUi=true :dbms:shadowJar` jeweils das Distributions-JAR bauen. Pro Lauf ein frisches Arbeitsverzeichnis und ein frisches `POLYPHENY_HOME` nutzen. Nach der Bereitschaftsmeldung des Servers den Client aus einem zweiten Terminal starten. Der Client erzeugt, füllt und entfernt seine eigene Tabelle. Für die vier Paare lautete die Reihenfolge vorher/nachher, nachher/vorher, vorher/nachher, nachher/vorher. [Client-Quellcode](../jdbc/FlagFrameJdbc.java)

```sh
# Server
export POLYPHENY_HOME=$(mktemp -d)
java -Xms256m -Xmx1g -Djava.awt.headless=true -jar "$SERVER_JAR" \
    -mode TEST -daemon -memoryCatalog -noAutoDocker -defaultStore hsqldb

# Client mit absolutem Pfad zu Checkout und Polypheny-JDBC-Treiber 3.1
mkdir -p jdbc-classes
javac -d jdbc-classes "$CHECKOUT/tools/performance/jdbc/FlagFrameJdbc.java"
java -Xmx256m -cp "jdbc-classes:$JDBC_JAR" FlagFrameJdbc
```
