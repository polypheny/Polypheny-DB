# Weitere Engpässe in TPC-C und TPC-H

Diese Messreihe setzt beim bereits optimierten Server der [vorherigen TPC-Auswertung](../README.md) an. Sie untersucht den Timeout von TPC-H Q5 bei Skalierungsfaktor 1 sowie die dort langsamer gewordenen TPC-C-Transaktionen StockLevel und Delivery. In den TPC-Vergleichen lief der Client über Prism/JDBC gegen einen frisch geladenen Polypheny-Server mit HSQLDB.

## Abschlussmessung mit allen Änderungen

| Messung | Ausgangsstand | Endstand | Ergebnis |
|---|---:|---:|---:|
| TPC-C, erfolgreiche Transaktionen pro Sekunde | 144,40 | 156,28 | +8,22 % |
| TPC-C StockLevel, mittlere Latenz pro Versuch | 11,142 ms | 1,713 ms | −84,63 % |
| TPC-C Delivery, mittlere Latenz pro Versuch | 25,159 ms | 23,907 ms | −4,98 % |
| TPC-H SF 0,01, Summe der Erstaufruf-Mediane aller 22 Abfragen | 7,251 s | 7,110 s | −1,95 % |
| TPC-H SF 0,01, Summe der Wiederholungsmediane aller 22 Abfragen | 1,229 s | 1,116 s | −9,17 % |
| TPC-H Q5 bei SF 1, erster Aufruf je Server | 3,692 s und einmal >90 s | 3,325 s im Median | beide Endserver erfolgreich |
| TPC-H Q5 bei SF 1, Wiederholung | 3,539 und 3,824 s auf einem Server | 3,094 s im Median | alle vier Wiederholungen korrekt |

Bei TPC-C lag der Durchsatz in allen vier unabhängigen Serverpaaren höher (+5,15 bis +10,71 %). Von 4.000 gewerteten Versuchen pro Build wurden jeweils 3.984 festgeschrieben. Die 16 erwarteten Rollbacks, die Datenbankzustände und die Leseprüfsummen stimmten überein. Delivery war in drei Paaren schneller und im vierten 2,06 % langsamer. [Transaktionstypen, Paarvergleiche und Rohwerte](tpcc.md)

Bei SF 0,01 lieferten beide Builds in allen 352 Aufrufen die erwarteten Ergebnisse. Q5 sank bei Wiederholung von 139,0 auf 33,3 ms und erklärt damit 105,7 der insgesamt 112,8 eingesparten Millisekunden. Die größte relative Zunahme betraf kalt Q17 (474 → 525 ms) und warm Q22 (21,0 → 22,7 ms). Die Summen gewichten jede Abfrage einmal. [Einzelmessungen und Grenzen des Vergleichs](tpch.md)

In der ersten Q5-Vergleichsreihe liefen beide Ausgangsserver in die Frist. Über beide Reihen hinweg gab es bei der Basis drei Timeouts auf vier Servern. Alle vier optimierten Server lieferten das Referenzergebnis. Die wechselnde Planwahl des Ausgangsstands macht einen einzelnen Beschleunigungsfaktor für SF 1 unzuverlässig. Der getrennte Diagnoselauf des Endstands meldete alle sechs an Q5 beteiligten Tabellenkardinalitäten korrekt, einschließlich 1.500.000 Bestellungen und 6.001.215 Auftragspositionen. Q7 brauchte am Zwischenstand in beiden SF-1-Kontrollen länger. In einem weiteren Paar am Endstand dauerte Q7 4,903 → 4,771 s, Q8 3,082 → 3,175 s und Q9 17,895 → 8,698 s. Insbesondere Q9 streute stark zwischen den Basisservern. [Q5-Einzelwerte, Pläne und Kontrollabfragen](tpch-sf1.md)

## Wirkung der einzelnen Änderungen

| Engpass | Änderung | Kontrollmessung |
|---|---|---|
| Im langsamen Q5-Plan bei SF 0,01 verband der Server Lieferanten und Kunden desselben Landes, bevor die zugehörigen Bestellungen feststanden. | Der Planer bevorzugt Gleichheiten auf dem vollständigen einspaltigen Primärschlüssel einer Tabelle. Damit verbindet Q5 die gefilterten Bestellungen mit dem richtigen Kunden. | Die Basis überschritt im ersten Paarvergleich zweimal 90 s und lieferte auf einem späteren Server den ersten korrekten Wert in 3,692 s. Allein die geänderte Join-Gewichtung lieferte das geprüfte Ergebnis in 3,376 s, bei Wiederholung in 3,156 s. [Pläne und SF-1-Messungen](tpch-sf1.md) |
| StockLevel materialisierte seine Join-Eingaben. Der Lagerzugriff nutzte nur den Warehouse-Teil des Index. | Der HSQLDB-Adapter verbindet die jüngsten Auftragspositionen direkt mit dem Lagerbestand. Dafür prüft er, ob ein physischer Index alle gebundenen Schlüsselspalten abdeckt. | Der isolierte Adapterfix verkürzte die vollständige StockLevel-Transaktion in beiden Paaren, im Median von 11,332 auf 1,870 ms (−83,50 %). Beide Pläne lieferten bei einer gezielten Kontrolle dieselben 13 Artikel. [Indexplan und Parameterreihenfolge](stock-level.md) |
| Delivery parste dieselben vorbereiteten UPDATE- und DELETE-Anweisungen für jeden Distrikt erneut. | Unterstützte Anweisungen erhalten bei jeder Ausführung eine private Kopie des vorbereiteten Syntaxbaums und werden im aktuellen Transaktionskontext validiert. | Bei den vier betroffenen SQL-Formen sank die Syntaxvorbereitung von 36,405 auf 1,680 µs und die Allokation von rund 106 auf 3 kB je Aufruf. Die isolierte Änderung bewegte die vollständige Delivery-Transaktion in den zwei Paaren um −4,64 % und +3,12 %. [Parser und Allokation](delivery-dml.md) · [Transaktionsmix](tpcc.md) |
| Beim parallelen Laden verlor die Tabellenstatistik Zeilen und Aufrufe. Eine gemeldete Indexgröße konnte den Eintrag löschen. | Zeilenzahl und Aufrufzähler werden je Tabelle atomar aktualisiert. Der Planer kann die aktuelle Zeilenzahl mit einem Zugriff lesen. | Acht Threads meldeten je 1.000 Inserts. Zuvor blieben in drei Versuchen 3.885, 1.098 und 7.823 Zeilen übrig. Danach standen in allen drei Versuchen genau 8.000 Zeilen und je 8.000 INSERT- und SELECT-Aufrufe in der Statistik. [Statistiktests und Ausgangswerte](statistics.md) |

## Ergebnisrichtigkeit und Tests

Der File-Adapter deckte einen Fehler auf, sobald der Planer einen Merge-Join mit nur einer Schlüsselspalte auswählte. Der Ausführer übergab eine ganze Zeile an den Schlüsselvergleich. Ein weiterer Test zeigte, dass zwei typisierte SQL-NULL-Werte bei gewöhnlicher Gleichheit fälschlich als Treffer zählten. Die Korrektur berücksichtigt die NULL-Semantik jedes Schlüssels und erhält Duplikate sowie die NULL-Erweiterung äußerer Joins. Der File-JDBC-Test zählt fünf Zeilen für gewöhnliche Gleichheit, 14 für nullsichere Gleichheit und sieben für die gemischte Bedingung. [JDBC-Regression](../../../../dbms/src/test/java/org/polypheny/db/sql/clause/SelectTest.java) · [Generierte Merge- und Hash-Pläne](../../../../plugins/sql-language/src/test/java/org/polypheny/db/algebra/enumerable/EnumerableMergeJoinTest.java)

Unter Java 17 und UTC liefen 703 Fälle aus Core, SQL-Plugin, Planer, Statistik- und HSQLDB/JDBC-Tests. 699 bestanden, vier wurden übersprungen. Auf dem File-Adapter bestanden 22 weitere SELECT- und Join-Tests, ein HSQLDB-spezifischer Test wurde übersprungen. Die Produktrevision der Abschlussmessung ist `60f8b5e47716a0a2e5dab9fe606e5eff3d18a304` (JAR-SHA-256 `acae9c4a4b7437486230beb8a1aa246922489f666159ddc5f81a66ab26b3d1d3`). Das JAR wurde unmittelbar vor dem Statistik-Commit mit dessen vollständigen Quelländerungen gebaut. Deshalb nennt seine generierte `version.properties` noch den Elterncommit `941682840`. Bei der wiederverwendeten Basisdistribution lautet dieses Feld `f9b5d8672`, beim ersten Zwischenstand `96b9fd4f5`. Die Berichte identifizieren die verwendeten Distributionen jeweils zusätzlich über ihre SHA-256-Prüfsumme. Alle 47 Klassendateien der in dieser Runde geänderten Produktquellen, einschließlich der eingebetteten Plugins und der übernommenen Änderungen aus `master`, wurden byteweise mit der Gradle-Ausgabe verglichen. Die Integrationstests liefen mit dem gemeinsamen Testserver-Setup aus `890fc06718a83c23dd9ab21404f835da75ebdfde`.

## Messbedingungen

TPC-C verwendet ein Warehouse, einen Client ohne Denkzeit, alle fünf OLTPBench-Verfahren und identische Eingaben. TPC-H vergleicht jede Ergebniszelle einschließlich der Zeilenzahl mit einer separaten DuckDB-Referenz. Bei SF 0,01 startet für jede der 22 Abfragen je Stand und Paar ein frischer Server. Bei SF 1 enthält die Datenbank 8.661.245 Zeilen. Laufzeiten, Fehlversuche und gegenläufige Kontrollwerte sind in den verlinkten Berichten einzeln aufgeführt. Die Zahlen beschreiben diese Entwicklungsbenchmarks auf Linux/arm64. [TPC-C-Methodik](tpcc.md) · [TPC-H bei SF 0,01](tpch.md) · [TPC-H bei SF 1](tpch-sf1.md)
