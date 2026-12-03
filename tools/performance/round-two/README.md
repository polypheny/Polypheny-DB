# Polypheny-DB · zweite Performance-Runde

Zehn zusätzliche Engpässe wurden am 2. Dezember 2026 gegen den Quellstand mit den fünf Verbesserungen der ersten Runde gemessen. Ausgewählt wurden wiederholte Arbeit und vermeidbare Allokationen in Pfaden für Planung, Ausführung, Typverarbeitung und Dateiannahme. Die Häufigkeit dieser Pfade hängt von Abfragen, Daten, Adapter und Konfiguration der jeweiligen Installation ab. [Erste Runde](../README.md)

## Wirkung je Änderung

Die Zeiten gelten für einen vollständigen Durchlauf der jeweiligen Tabellenzeile. „Gesamtstand“ vergleicht den Stand nach Runde eins mit allen zehn neuen Änderungen. „Einzeln“ vergleicht dieselbe Basis mit ausschließlich der für diese Zeile geänderten Klasse einschließlich ihrer inneren Klassen. Ein Faktor von 4× bedeutet ein Viertel der ursprünglichen Zeit. Die Heap-Spalte zählt neu allozierte Bytes des ausführenden Threads in dezimalen MB.

| Arbeitsumfang je Durchlauf | Vorher (ms) | Nachher (ms) | Gesamtstand | Einzeln | Heap vorher → nachher (MB) |
|---|---:|---:|---:|---:|---:|
| 32 Werte als konkreten Cypher-Datumstyp deserialisieren | 10,378 | 0,00233 | 4.448× | 4.188× | 27,707 → 0,016 |
| Eine 64-KiB-Datei bei aktiviertem Upload-Cache einlesen und prüfen | 19,062 | 0,0305 | 626× | 619× | 0,200 → 0,200 |
| 512 Teilmengenprüfungen und 25.664 Spaltenpositionen in Gruppierungsschlüsseln | 9,082 | 0,0369 | 246× | 232× | 0 → 0 |
| Zwei Abhängigkeitsgraphen mit insgesamt 10.240 Knoten topologisch sortieren | 10,729 | 0,302 | 35,5× | 32,0× | 0,805 → 0,951 |
| 2.048 kurze Cypher-Ausschnitte aus langen Unicode-Strings bilden | 1,260 | 0,0828 | 15,2× | 18,0× | 0,310 → 0,310 |
| 8 Listen mit je 512 häufig kollidierenden Spaltennamen eindeutig machen | 5,469 | 0,384 | 14,3× | 14,3× | 6,332 → 0,439 |
| In 64 MQL-Dokumenten je 8 Feldpfade aus 12 Array-Dokumenten projizieren | 2,292 | 0,393 | 5,84× | 6,80× | 14,157 → 1,414 |
| 65.536 SQL-Vergleiche zwischen INTEGER und BIGINT ausführen | 0,285 | 0,0644 | 4,42× | 3,73× | 5,243 → 0 |
| 64 SQL-Binärliterale verschiedener Länge aufbauen und ihren Typ ableiten | 1,878 | 0,437 | 4,30× | 3,54× | 5,737 → 1,089 |
| 8.192 vorzeichenbehaftete DECIMAL-Parameter binden und Werte prüfen | 0,678 | 0,197 | 3,44× | 3,12× | 7,941 → 1,948 |

Die Gesamtmessung enthält 546 Einzelwerte für zehn Last- und drei Kontrollfälle. Hinzu kommen 140 Einzelwerte für die isolierten Änderungen. Die Prüfsumme jeder Arbeitslast stimmte über Varianten, JVMs und Messreihen hinweg überein. [Gesamtmessung](samples.csv) · [Einzeländerungen](single-change.csv) · [Vorabmessung](pilot.csv)

## Ursachen und Änderungen

1. **Typisierte Deserialisierung.** Das Dekodieren über `deserialize(payload, Klasse)` konnte bei jedem Aufruf eine Serializerklasse generieren und laden. Der Core-Klassenlader verwendet die für den konkreten Typ erzeugte Klasse erneut. Die Aufrufer erhalten weiterhin eigene Serializerinstanzen. Der Messwert beschreibt den warmen Pfad mit bekanntem Typ. Die Katalogkopie verwendet dieselbe API. Klassen fremder Lader werden separat behandelt, damit keine zusätzlichen Cache-Schlüssel das Entladen von Plugins behindern. [PolySerializable.java](../../../core/src/main/java/org/polypheny/db/type/PolySerializable.java)
2. **Dateiannahme.** Der Medien-Cache forderte beim Füllen für jedes Byte einen eigenen Lesevorgang an. Jetzt fordert er den verbleibenden Bereich am Stück an und verarbeitet auch Teil-Lesevorgänge. Gemessen wurde ein dateibasierter Stream mit 65.536 Bytes bei einer Cache-Grenze von 65.537 Bytes. Die Voreinstellung `runtime/fileHandleCacheSize=0` nimmt einen anderen Pfad. [FileInputHandle.java](../../../core/src/main/java/org/polypheny/db/util/FileInputHandle.java)
3. **Gruppierungsschlüssel.** Aggregationsregeln prüfen Teilmengen und ordnen Spalten ihrer Position in der Gruppe zu. `ImmutableBitSet` prüft die Teilmenge in 64-Bit-Wörtern und zählt für die Position die gesetzten Bits vor der Spalte mit `Long.bitCount`. Gemessen wurden Schlüssel für 256 Spalten, einschließlich fehlender Spalten. [ImmutableBitSet.java](../../../core/src/main/java/org/polypheny/db/util/ImmutableBitSet.java)
4. **Topologische Sortierung.** Der Planer entfernte bereite Knoten am Anfang einer Arrayliste. Bereits das Entfernen aller Startknoten aus der Eingangsgrad-Tabelle konnte bei vielen unabhängigen Knoten quadratisch werden. Jetzt entfernt ein Iterator die Startknoten beim ersten Durchlauf. Eine FIFO-Warteschlange liefert jeden nächsten Knoten in konstanter Zeit. Die Listenknoten kosten hier zusätzlich 145.280 Byte pro Durchlauf. [TopologicalOrderIterator.java](../../../core/src/main/java/org/polypheny/db/util/graph/TopologicalOrderIterator.java)
5. **Cypher-Textfunktionen.** `LEFT`, `RIGHT` und `SUBSTRING` bestimmten zunächst die Codepoint-Anzahl des gesamten Strings. Für kurze Ausschnitte ermitteln sie die UTF-16-Grenzen jetzt direkt vom angeforderten Ende oder Startpunkt aus. Bei großen Grenzen zählt die Implementierung bei Bedarf nach. Der Test umfasst gemischten Text mit Zeichen außerhalb der BMP und Ausschnitte von 8 bis 23 Codepoints. [CypherScalarFunction.java](../../../core/src/main/java/org/polypheny/db/functions/CypherScalarFunction.java)
6. **Spaltennamen.** Bei Kollisionen begann die Suche nach freien numerischen Suffixen jedes Mal bei null. Die eingebaute Namensvergabe merkt sich für jeden Ursprungsnamen den nächsten Versuch, sobald eine Kollision auftritt oder ein Name generiert werden muss. Benutzerdefinierte Namensgeber behalten ihre bisherige Aufruffolge. [ValidatorUtil.java](../../../core/src/main/java/org/polypheny/db/util/ValidatorUtil.java)
7. **MQL-Inklusionsprojektion.** Die Projektion filterte an jedem Dokumentfeld die Liste der angeforderten Pfade und legte Teillisten an. Ein Präfixbaum pro Projektionsaufruf fasst gemeinsame Pfade zusammen. Für verschachtelte Dokumente und Arrays genügt dann ein Nachschlagen je Feld. Die Ausgabe durchläuft die Felder weiter in Dokumentreihenfolge. [MqlFunctions.java](../../../core/src/main/java/org/polypheny/db/functions/MqlFunctions.java)
8. **SQL-Gleichheit.** Die lokale numerische Gleichheitsprüfung konvertierte auch zwei ganze Zahlen in `BigDecimal`. Zwei Werte der Klassen `PolyInteger` oder `PolyLong` werden jetzt verlustfrei als `long` verglichen. Im Test mit 16.384 Treffern entfielen alle gemessenen Heap-Allokationen. [Functions.java](../../../core/src/main/java/org/polypheny/db/functions/Functions.java)
9. **Binärliterale.** Für die Typbreite eines Binärwerts wurde jedes Byte in eine Zeichenkette aus acht Bits formatiert. `PolyBinary.getBitCount()` berechnet sie jetzt direkt aus der Arraylänge. Der Lastfall umfasst leere Literale, führende Nullen sowie gerade und ungerade Hexadezimallängen. [PolyBinary.java](../../../core/src/main/java/org/polypheny/db/type/entity/PolyBinary.java)
10. **DECIMAL-Parameter.** Beim Binden prüfte der DBMS-Prozessor die Präzision mittels regulärem Ausdruck und mehreren String-Ersetzungen für jeden Wert. Ein Längentest und bei Bedarf ein einfacher Zähldurchlauf bilden dieselben Breitenregeln ab, auch für Vorzeichen, führende Null und Exponentenschreibweise. [DataContextImpl.java](../../../dbms/src/main/java/org/polypheny/db/processing/DataContextImpl.java)

## Kontrollfälle und Messprotokoll

| Kontrollfall je Durchlauf | Vorher (ms) | Nachher (ms) | Beobachtung |
|---|---:|---:|---|
| 2.048 kurze Ausschnitte aus langen ASCII-Strings | 0,0611 | 0,0584 | Die Bereiche der drei JVM-Mediane überlappen. Gleiche Allokation von 186.368 Byte. |
| 2.048 flache MQL-Dokumente mit vier Feldern auf ein Feld projizieren | 0,526 | 0,139 | 3,80× schneller. Allokation von 5,276 auf 1,491 MB gesunken. |
| 8 Listen mit je 512 bereits eindeutigen Namen | 0,289 | 0,290 | 0,4 % längere Zeit bei überlappenden JVM-Medianen. Gleiche Allokation von 218.240 Byte. |

Der Vorablauf verglich beide Varianten einmal pro Lastfall. In der Hauptreihe liefen pro Variante und Lastfall drei frische JVMs, je mit mindestens vier Aufwärmdurchläufen und mindestens 500 ms Aufwärmzeit. Es folgten sieben Einzelmessungen. Die Varianten wechselten je JVM-Paar ihre Startreihenfolge. Die Tabelle zeigt den Median der drei JVM-Mediane. Jede Arbeitslast prüft ihr Ergebnis. Setup und Serverstart liegen außerhalb der Zeitmessung. Für die Zurechnung lief derselbe Benchmark mit je einer frischen JVM pro Seite und genau einer ausgetauschten Klasse samt inneren Klassen. Diese Operatorreihen liefen seriell unter macOS 27.2 auf arm64 mit Temurin 17.0.16+8 und 512 MiB festem Heap. Für den Durchsatz einer konkreten Installation fehlen deren Abfragemix und Parallelität.

## Vollständige SQL-Abfragen über JDBC

Ein Client schickte pro Messwert 16 verschiedene `SELECT X'…'` mit je 1 KiB Binärdaten über JDBC und Prism an das DBMS. Jede Abfrage lieferte genau eine Zeile. Der Client prüfte deren Inhalt byteweise und schloss das Resultset innerhalb des Messfensters. Pro Serverstart waren alle 176 Literale einschließlich der Aufwärmläufe verschieden. Die Testinstanzen verwendeten den Standardstore HSQLDB. Für diese Literale war kein Tabellenzugriff erforderlich.

| Zeit für 16 Abfragen | JVM-Paar 1 | JVM-Paar 2 | Median der JVM-Mediane |
|---|---:|---:|---:|
| Stand nach Runde eins | 34,279 ms | 32,469 ms | 33,374 ms |
| Stand mit allen zehn Änderungen | 25,867 ms | 26,066 ms | 25,966 ms |

Die verstrichene Zeit sank für diese Clientlast um **22,2 %**. Der Aufwand für Übertragung, Planung, Ausführung und Ergebnisprüfung ist hier enthalten. Der isolierte Operatorversuch zur Typbreite erreichte 3,54×. Die vier vollständigen Server- und Client-Paare liefen nacheinander in der Reihenfolge Ausgangsstand, Änderung, Änderung, Ausgangsstand. Je Instanz wurden vier Warmup- und sieben Messdurchläufe ausgeführt, insgesamt 704 geprüfte Abfragen. Umgebung war Docker auf Linux/arm64 mit Temurin 17.0.21+9, vollständig gebauten DBMS-JARs und JDBC-Treiber 3.1. [JDBC-Messwerte](jdbc.csv) · [JDBC-Client](../jdbc/BinaryLiteralJdbc.java)

## Korrektheit

335 Tests bestanden, zwei Core-Tests waren übersprungen. Die vollständige Core-Suite lieferte 255 bestandene Tests und der File-Adapter sechs. Dazu kamen 37 SQL-Tests, 29 DBMS-Tests für Parameter, Serialisierung und Cypher sowie alle acht MQL-Integrationstests für Projektionen.

Die Regressionstests prüfen unter anderem kurze Lesevorgänge an der Dateigrenze, parallelen Serializerzugriff, Ganzzahlen oberhalb der Double-Präzision, Spaltenpositionen an 64-Bit-Grenzen, DECIMAL-Präzisionsfehler, Unicode-Codepoints und die Reihenfolge projizierter BSON-Felder in verschachtelten Arrays. [Dateiannahme](../../../core/src/test/java/org/polypheny/db/util/FileInputHandleTest.java) · [Serializer](../../../core/src/test/java/org/polypheny/db/type/PolySerializableTest.java) · [DECIMAL-Grenzen](../../../dbms/src/test/java/org/polypheny/db/processing/DecimalParameterPrecisionTest.java) · [MQL-Integration](../../../dbms/src/test/java/org/polypheny/db/mql/MqlProjectionSemanticsTest.java)

## Reproduktion

Basis ist Commit `cb9453a36006f080878af0b13dfce4e2194fc241` mit dem gemessenen Git-Baum `b099edf1424812617af3b78693e598db542b406b`. Er enthält die Änderungen der ersten Runde auf Commit `44789d3858e68aab8526cda0eb634e1464b0a1e4`. Die folgenden Befehle exportieren ihn in ein neues temporäres Verzeichnis. Sie setzen Python 3, ein JDK 17 in `JAVA_HOME` und die Gradle-Abhängigkeiten des Projekts voraus.

```sh
basis=$(mktemp -d)
git archive cb9453a36006f080878af0b13dfce4e2194fc241 | tar -x -C "$basis"
kandidat=$(mktemp -d)
git archive 24ad3696139f113ddb9a0a32271a4adf7ebad144 | tar -x -C "$kandidat"
python3 "$kandidat/tools/performance/compare.py" "$basis" "$kandidat" /tmp/polypheny-runde2.csv --cases \
    upload typed-decode binary-width group-keys topological aliases integer-eq mql-project \
    unicode-slice decimal-bind ascii-slice mql-flat aliases-distinct
python3 "$kandidat/tools/performance/round-two/isolate.py" "$basis" "$kandidat" /tmp/polypheny-runde2-einzeln.csv
```

Für einen gezielten Nachtest `--cases` auf die gewünschten Namen beschränken. `--round-two` wählt die zehn Hauptfälle. Beim Einzelvergleich stellt das Skript für jeden Fall nur die kompilierte Klasse der betreffenden Änderung und ihre inneren Klassen vor den Klassenpfad der Basis. Die Auswahl ist im Skript angegeben. [Vergleichstreiber](../compare.py) · [Einzelvergleich](isolate.py)

Für den JDBC-Vergleich in beiden Quellständen `./gradlew -PwithoutpullingUi=true :dbms:shadowJar` bauen. Jede der vier Server- und Client-Instanzen in einem frischen Arbeitsverzeichnis starten und dem Server ein eigenes `POLYPHENY_HOME` geben. Der Client akzeptiert die JDBC-URL als optionales Argument. Die Voreinstellung verwendet Prism auf `127.0.0.1:20590`.

```sh
java -Xms256m -Xmx1g -Djava.awt.headless=true -jar /pfad/zum/dbms-0.10.1-SNAPSHOT.jar \
    -mode TEST -daemon -memoryCatalog -noAutoDocker -defaultStore hsqldb
```

Sobald der Server bereit ist, den Client in einem zweiten Terminal starten. Sein Ausgabeformat enthält Messnummer, Millisekunden je 16 Abfragen, Zeilenzahl und CRC32.

```sh
java -Xmx256m -cp /pfad/zum/polypheny-jdbc-driver-3.1.jar \
    /pfad/zum/checkout/tools/performance/jdbc/BinaryLiteralJdbc.java
```
