# Polypheny-DB · vierte Performance-Runde

Zehn weitere Engpässe wurden am 2. Dezember 2026 gegen den vollständigen Stand nach Runde drei gemessen. Neben der Wirkung jeder Einzeländerung erfasst ein JDBC-Test die Antwortzeit für eine Tabelle mit 4.096 Zeilen und acht booleschen oder NULL-Werten pro Zeile. [Erste Runde](../README.md) · [Zweite Runde](../round-two/README.md) · [Dritte Runde](../round-three/README.md)

## Wirkung je Maßnahme

„Gesamt“ vergleicht die zwei vollständigen Stände. „Einzeln“ misst denselben Lastfall mit genau einer geänderten Klasse auf dem alten Stand. Alle zehn Maßnahmen verkürzten die Laufzeit in beiden Vergleichen. Die Zeiten und Heap-Allokationen beziehen sich auf jeweils einen Durchlauf des angegebenen Arbeitsumfangs.

| Arbeitsumfang je Durchlauf | Vorher (ms) | Nachher (ms) | Gesamt | Einzeln | Heap vorher → nachher (MB) |
|---|---:|---:|---:|---:|---:|
| 2.048 fünf Ebenen tiefe Array-Paare vergleichen | 1,230 | 0,136 | 9,02× | 8,34× | 4,660 → 0,080 |
| Vier Metadatenmuster auf 1.024 Tabellennamen anwenden | 0,540 | 0,0683 | 7,91× | 7,27× | 6,769 → 0,017 |
| Minimum oder Maximum als Cypher-Perzentil für 32 Gruppen à 512 Werte berechnen | 1,089 | 0,145 | 7,51× | 7,00× | 9,845 → 1,274 |
| 4.096 vorhandene Felder in einem Dokumenttyp mit 128 Feldern suchen | 1,325 | 0,257 | 5,17× | 4,81× | 2,982 → 0,000 |
| 128 gewichtete L1-Distanzen bei 256 Dimensionen berechnen | 0,357 | 0,104 | 3,42× | 3,35× | 0,482 → 0,006 |
| 2.048 Ausdrucksbäume mit je sieben Additionen besuchen und bei Bedarf umschreiben | 0,203 | 0,0615 | 3,30× | 3,39× | 1,487 → 0,028 |
| 8.192 BSON-Zeichenkettenpaare vergleichen | 0,210 | 0,0864 | 2,43× | 2,45× | 1,715 → 0,248 |
| Prism-Ergebnis mit 4.096 Zeilen und acht booleschen oder NULL-Werten je Zeile kodieren | 1,134 | 0,864 | 1,31× | 1,32× | 9,073 → 2,782 |
| 2.048 Planliterale für BOOLEAN, INTEGER, BIGINT und DECIMAL erzeugen und formatieren | 0,0713 | 0,0551 | 1,29× | 1,46× | 0,512 → 0,364 |
| 64 Binärwerte à 1 KiB als Hextext unterschiedlicher Breite ausgeben | 0,199 | 0,158 | 1,26× | 1,41× | 0,402 → 0,201 |

## Wirkung am JDBC-Client

Der Client las eine HSQLDB-Tabelle vollständig über eine lokale Prism-Verbindung. Vom Aufruf von `SELECT * FROM bench_flags` bis zum Schließen des Resultsets sank die gemessene Zeit von **18,94 auf 18,48 ms** je Abfrage (**2,4 % weniger**). Der geänderte Stand war in allen vier Paaren schneller. Die vier am Client gemessenen JVM-Mediane lagen vorher bei 18,76, 20,40, 18,83, 19,06 ms und nachher bei 18,22, 18,74, 18,36, 18,61 ms.

Der Unterschied beträgt rund 0,46 ms je Scan. Die Abfrage umfasst auch das Lesen aus HSQLDB, den Transport, die JDBC-Dekodierung und die Wertprüfung. Der separate Frame-Benchmark misst die Serverseite und zeigt, dass für die 4.096 Zeilen rund 6,3 MB weniger Heap alloziert werden. Die JDBC-Zahl gilt für diesen Abfragetyp auf einer lokalen Verbindung.

Für jeden der acht Läufe starteten ein frischer Server und ein frischer JDBC-Client. Jeder Client führte vier Aufwärm- und sieben Messabfragen aus. Der Client prüfte pro Abfrage alle 4.096 eindeutigen IDs und 32.768 Flag-Werte einschließlich NULL. Alle 56 Messwerte hatten die Prüfsumme 55.039.334.400. Die Varianten starteten paarweise abwechselnd zuerst. Die vollständigen DBMS-JARs liefen in getrennten Linux/arm64-Containern mit Temurin 17.0.21+9 und JDBC 3.1. Die eingebetteten Prism-Serializer- und RexShuttle-Klassen stimmten byteweise mit dem jeweiligen Build überein. [JDBC-Rohdaten](jdbc.csv) · [JDBC-Client](../jdbc/FlagFrameJdbc.java)

## Kontrollfälle und Nachbesserung

| Kontrollfall je Durchlauf | Vorher (ms) | Nachher (ms) | Faktor | Heap vorher → nachher (MB) |
|---|---:|---:|---:|---:|
| 8.192 BSON-Textpaare mit langem gemeinsamem Unicode-Präfix | 3,986 | 1,031 | 3,86× | 23,982 → 3,000 |
| 1.024 gewichtete L1-Distanzen bei vier Dimensionen | 0,107 | 0,0416 | 2,58× | 0,762 → 0,049 |
| Vier Metadatenmuster auf acht Tabellennamen | 0,0067 | 0,0033 | 2,03× | 0,054 → 0,008 |
| 512 binäre Ausdrücke mit jeweils einem ersetzten Operanden | 0,0076 | 0,0050 | 1,52× | 0,053 → 0,037 |
| 32 Gruppen à 512 Werte mit Perzentil 0,25 oder 0,75 | 0,614 | 0,601 | 1,02× | 0,257 → 0,257 |

Beim Ausdrucksbesucher fiel im Vorablauf ein Nachteil für kleine, stets umgeschriebene Bäume auf. Nach der ersten Messung bewahrte der Benchmark jede zurückgegebene Wurzel auf und prüfte pro Durchgang die tatsächlich ersetzte Blattreferenz. Mit diesem Messaufbau stieg die Zeit für 512 binäre Umschreibungen im Zwischenstand von 0,0077 auf 0,0085 ms. Daraufhin erhielt der Besucher einen direkten Pfad für unveränderliche Operandenpaare. Im endgültigen Build sank die Zeit für diese Arbeitslast von 0,0076 auf 0,0050 ms. [Erster Vorablauf](pilot.csv) · [Ergänzende Kontrollläufe](pilot-controls.csv) · [Überarbeiteter Vorablauf für Ausdrucksbäume](pilot-rewrite.csv) · [Zwischenstand mit drei JVM-Paaren](interim-rewrite.csv)

Auch die kleinen Katalog- und Vektorfälle profitierten. Bei langen gemeinsamen Unicode-Präfixen sank die Allokation pro 8.192 BSON-Vergleichen von rund 24 auf 3 MB. Für innere Perzentile blieb sie bei rund 0,257 MB, die gemessenen Zeiten lagen rund 2 % auseinander.

## Was sich im Code geändert hat

1. **Vergleich verschachtelter Arrays.** Bei der ersten Abweichung rief `PolyList.compareTo` denselben Elementvergleich erneut auf, um sein bereits berechnetes Ergebnis zurückzugeben. Die Wiederholung vervielfachte sich bei jeder Verschachtelungsebene. Der Vergleich verwendet das erste Ergebnis direkt. Die bestehende Sortierung nach Länge und anschließend nach Elementen bleibt erhalten. Der Benchmark umfasst gleiche, kleinere und größere Arrays. [PolyList.java](../../../core/src/main/java/org/polypheny/db/type/entity/PolyList.java)
2. **Tabellensuche im Katalog.** Bei einer Metadatenanfrage übersetzte und kompilierte der Katalog das Namensmuster für jede einzelne Tabelle. Jetzt kompiliert er es einmal pro Anfrage und verwendet denselben Matcher über die Tabellen dieses Namensraums. Groß- und Kleinschreibung folgen den bisherigen Regeln. [LogicalRelSnapshotImpl.java](../../../core/src/main/java/org/polypheny/db/catalog/snapshot/impl/LogicalRelSnapshotImpl.java)
3. **Cypher-Perzentile.** Für ein Perzentil von 0 oder 1 sammelte und sortierte die Aggregation alle Gruppenwerte. Ein Durchlauf bestimmt jetzt das Extremum. Bei numerisch gleichen Werten liefert er wie die stabile Sortierung das erste Minimum oder das letzte Maximum. Das bewahrt den konkreten Zahlentyp, etwa bei einer Gruppe mit INTEGER und BIGINT. Für die übrigen Perzentile verwendet die Aggregation weiterhin die Sortierung und bei Bedarf Interpolation. [CypherFunctions.java](../../../core/src/main/java/org/polypheny/db/functions/CypherFunctions.java)
4. **Felder in Dokumenttypen.** Bei jedem Nachschlagen erstellte der Planer zunächst die vollständige Liste aller Feldnamen. Er durchsucht jetzt die Feldobjekte direkt und kann beim ersten Treffer abbrechen. Bei einem unbekannten Namen ergänzt er den dynamischen Dokumenttyp wie bisher. [DocumentType.java](../../../core/src/main/java/org/polypheny/db/algebra/type/DocumentType.java)
5. **Vektordistanzen.** Für eine gewichtete Distanz kopierte die Laufzeit die Koordinaten beider Vektoren und die Gewichte in drei Listen. Bei rein numerischen Eingaben prüft sie die Elementtypen und verwendet die vorhandenen Listen. Gemischte Eingaben mit Textkoordinaten durchlaufen die bisherige Zahlenkonvertierung. Gemessen wurde die gewichtete Manhattan-Distanz. [Functions.java](../../../core/src/main/java/org/polypheny/db/functions/Functions.java)
6. **BSON-Zeichenketten.** Der Vergleich erzeugte stets zwei vollständige UTF-8-Bytearrays. Der neue Pfad überspringt gleiche Zeichen und berechnet bei einer ersten Abweichung zwischen zwei ASCII-Zeichen die Byte-Differenz direkt. Unicode-Abweichungen und echte Präfixe verwenden den bisherigen UTF-8-Vergleich. Der Regressionstest prüft den vollständigen Rückgabewert auch für ungepaarte Surrogate. [MqlFunctions.java](../../../core/src/main/java/org/polypheny/db/functions/MqlFunctions.java)
7. **Ausdrucksbäume im Planer.** Der Besucher baute an jedem Aufrufknoten eine neue Operandenliste auf. Bei einer unveränderlichen Liste beginnt er damit jetzt erst am ersten ersetzten Operanden. Für die häufigen Operatoren mit zwei Operanden kann er die beiden besuchten Werte direkt zurückgeben. Bei einer veränderlichen Eingabeliste sichert er die besuchten Operanden weiterhin unmittelbar. Im Hauptfall ändern sich acht von 128 Projektionen pro Durchgang. [RexShuttle.java](../../../core/src/main/java/org/polypheny/db/rex/RexShuttle.java)
8. **Textdarstellung von Binärwerten.** Die Hexausgabe erzeugte zusätzlich zum Ergebnis ein `BitSet`, um über eine führende Null zu entscheiden. Jetzt kodiert `HexFormat` die Bytes direkt in Großbuchstaben. Die Ausgabe berücksichtigt die explizite Breite und prüft das erste Halbbyte, wenn die Breite fehlt. Das betrifft die Textausgabe, nachdem ein Binärwert bereits vorliegt. [PolyBinary.java](../../../core/src/main/java/org/polypheny/db/type/entity/PolyBinary.java)
9. **Planliterale.** Für den Text, den der Planer zur Identifikation eines Literals verwendet, reservierte er einen `StringWriter` und einen `PrintWriter`. Jetzt schreibt er in einen `StringBuilder` und fragt die Typdarstellung nur bei Bedarf ab. Anführungszeichen, Zahlensuffixe, Typangaben und Dokument-Zeilenumbrüche sind Teil der geprüften Ausgabe. [RexLiteral.java](../../../core/src/main/java/org/polypheny/db/rex/RexLiteral.java)
10. **Prism-Ergebniszeilen.** Der Serializer erstellte für jedes boolesche Feld und jedes NULL-Feld neue Protobuf-Nachrichten. Jetzt teilen sich diese Werte drei unveränderliche Nachrichten. `false` bleibt auf dem Draht ausdrücklich als BOOLEAN gekennzeichnet. Der Benchmark erzeugt einen vollständigen Frame, kodiert ihn als Bytes und prüft ihn gegen eine unabhängig aus Protobuf-Nachrichten aufgebaute Referenz. [PolyValueSerializer.java](../../../plugins/prism-interface/src/main/java/org/polypheny/db/prisminterface/utils/PolyValueSerializer.java)

## Korrektheit

443 Tests bestanden. In der vollständigen Core-Suite bestanden 269 Tests, zwei waren übersprungen. Hinzu kamen 38 Prism-Tests, 53 SQL- und Volcano-Planertests, 38 DBMS-Tests für Katalog, Planung und Cypher sowie 45 SQL- und MQL-Integrationstests mit HSQLDB. Für die drei Prism-Testklassen lief jeweils eine eigene JVM, da zwei Klassen das DBMS starten und eine den globalen Testmodus direkt initialisiert.

Die Regressionstests prüfen unter anderem das Wire-Format von BOOLEAN und NULL, die Ausgabebreite von Hexwerten, Unicode einschließlich ungepaarter Surrogate, die stabilen Typen bei numerisch gleichen Perzentilwerten sowie die Reihenfolge der Besuche beim Umschreiben von Ausdrücken. Zusätzlich ergaben 88.064 Hexformatierungen und Array-Vergleiche, 4.096 BSON-Textpaare und 144 Kombinationen von Wertfamilie und Ergebnistyp für Literale die gleichen Ergebnisse bzw. Fehler wie im Ausgangsstand. Jeder der drei Literal-Digest-Modi wurde geprüft. [Prism-Drahtformat](../../../plugins/prism-interface/src/test/java/org/polypheny/db/prisminterface/PrismValueTest.java) · [Ausdrucksbesucher](../../../core/src/test/java/org/polypheny/db/rex/RexShuttleTest.java) · [Perzentile](../../../dbms/src/test/java/org/polypheny/db/cypher/CypherFunctionsTest.java) · [BSON-Sortierung](../../../dbms/src/test/java/org/polypheny/db/mql/MqlExprBsonOrderTest.java)

## Messverfahren und Reproduktion

Der Ausgangsstand enthält die 25 Änderungen aus den ersten drei Runden. Basis ist Commit `3cdf0d8421d4a46e4e3627bb58161cedd3222bc2` mit dem gemessenen Git-Baum `af6d66b0f9f3e9f7dbd0f7949e554b8c8b40b5c2`. Die zehn neuen Fälle wurden anhand von wiederholter Arbeit und vermeidbaren Allokationen in regulären Ausführungspfaden ausgewählt. Ihre Häufigkeit im Produktionsbetrieb hängt insbesondere von Abfragemix, Datentypen und Adapter ab.

Die Operatoren liefen seriell unter macOS 27.2 auf arm64 mit Temurin 17.0.16+8 und 512 MiB festem Java-Heap. Beide Stände führten identischen Benchmarkcode aus. Jede JVM wärmte mindestens vier Durchläufe und mindestens 500 ms auf. Danach folgten sieben Einzelmessungen. Die Hauptreihe umfasst drei JVM-Paare pro Fall mit wechselnder Startreihenfolge. Die Tabellen nennen den Median der drei JVM-Mediane und die Allokation des ausführenden Threads in dezimalen MB je Arbeitsumfang. Der Faktor ist die Zeit vorher geteilt durch die Zeit nachher. Für die Zurechnung lief jeder Hauptfall zusätzlich in einem frischen JVM-Paar mit ausschließlich der geänderten Klasse samt inneren Klassen auf dem Klassenpfad des Ausgangsstands. [Hauptreihe](samples.csv) · [Einzelmaßnahmen](single-change.csv) · [Zuordnung zu den Klassen](../isolate.py)

Mit JDK 17 in `JAVA_HOME`, Python 3 und den Projektabhängigkeiten lassen sich die Reihen aus dem geänderten Checkout wiederholen. Der Vergleichstreiber baut beide Klassenpfade. Für eine Auswahl aller zehn Hauptfälle genügt `--round-four`.

```sh
basis=$(mktemp -d)
git archive 3cdf0d8421d4a46e4e3627bb58161cedd3222bc2 | tar -x -C "$basis"
kandidat=$(mktemp -d)
git archive 5bcebefff1affb4c6913830d5f7035bdb988b6ef | tar -x -C "$kandidat"
python3 "$kandidat/tools/performance/compare.py" "$basis" "$kandidat" /tmp/polypheny-runde4.csv --cases \
    prism-flags catalog-pattern array-order binary-text document-fields expression-visit \
    literal-digest vector-distance bson-strings percentile-ends small-catalog \
    small-rewrite small-vector bson-prefix percentile-interior
python3 "$kandidat/tools/performance/isolate.py" "$basis" "$kandidat" /tmp/polypheny-runde4-einzeln.csv --round-four
```

Der JDBC-Client benötigt den Polypheny-JDBC-Treiber 3.1. In jedem Checkout das Server-JAR mit `./gradlew -PwithoutpullingUi=true :dbms:shadowJar` bauen. Für jeden Lauf Server und Client mit frischem Arbeitsverzeichnis und isoliertem `POLYPHENY_HOME` starten. Die folgenden Befehle verwenden absolute Pfade in `SERVER_JAR`, `JDBC_JAR` und `CHECKOUT`. Den Client ausführen, sobald der Server Abfragen annimmt. Tabellenaufbau, Befüllen und Aufräumen liegen außerhalb der Zeitmessung. [JDBC-Client](../jdbc/FlagFrameJdbc.java)

```sh
# Server
export POLYPHENY_HOME=$(mktemp -d)
java -Xms256m -Xmx1g -Djava.awt.headless=true -jar "$SERVER_JAR" \
    -mode TEST -daemon -memoryCatalog -noAutoDocker -defaultStore hsqldb

# Client in einem zweiten Terminal
client=$(mktemp -d)
javac -d "$client" "$CHECKOUT/tools/performance/jdbc/FlagFrameJdbc.java"
java -Xmx256m -cp "$client:$JDBC_JAR" FlagFrameJdbc
```
