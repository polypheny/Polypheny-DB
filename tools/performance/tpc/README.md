# TPC-C und TPC-H auf Polypheny-DB

Die [Folgemessung zu Q5, StockLevel und Delivery](blockers/README.md) verwendet den Endstand dieser Reihe als Ausgangspunkt und untersucht die drei dort verbliebenen Engpässe.

## TPC-C mit einem Warehouse

Über alle fünf Transaktionstypen stieg der Durchsatz von **123,88 auf 133,59 Commits/s (+7,84 %)**. Der Endstand war in allen vier Serverpaaren schneller. Für NewOrder allein stieg der Durchsatz von 3.328,42 auf 3.589,31 erfolgreichen Transaktionen pro Minute. Identische Eingaben ergaben je Stand 3.984 Commits und 16 erwartete Rollbacks bei 4.000 gewerteten Versuchen. [Einzelfenster und Eingabeprüfungen](tpcc.md)

| Mittlere Latenz je Transaktionsversuch | Vorher | Nachher | Änderung |
|---|---:|---:|---:|
| NewOrder | 11,312 ms | 10,030 ms | −11,33 % |
| Payment | 3,252 ms | 3,140 ms | −3,44 % |
| OrderStatus | 1,911 ms | 1,798 ms | −5,93 % |
| StockLevel | 10,234 ms | 10,492 ms | +2,51 % |
| Delivery | 26,809 ms | 27,592 ms | +2,92 % |

Der Einzelterminaltest misst ein vollständig geladenes Warehouse ohne Denkzeit. Nach jedem Fenster wurden unter anderem Auftragspositionen, offene Aufträge und Kontostände zwischen den Ständen abgeglichen. In einer eigenen Vorstufe nach der Parser- und Planeränderung stieg der Durchsatz um 7,63 %. Delivery benötigte dort 1,73 % mehr Zeit. [Zwischenstände und Kontrollen](tpcc.md)

## TPC-H mit allen 22 Abfragen bei SF 0,01

Der Ausgangsstand lieferte für **14 von 22** Abfragen das Referenzergebnis innerhalb von 45 Sekunden. Der Endstand bestand **alle 176 Ergebnisprüfungen**. Pro Abfrage und Stand wurden zwei frische Server gestartet. Jeder Server führte die Abfrage viermal aus. Die Referenz stammt aus DuckDB auf denselben DBGEN-Daten. Q1 und Q11 verwenden auf beiden Ständen dieselbe dokumentierte SQL-Anpassung. [Methodik und Verifikation](tpch.md) · [Rohdaten](results/tpch-samples.csv)

| Abfrage | Erster Aufruf vorher → nachher | Wiederholung vorher → nachher |
|---|---:|---:|
| Q1, Preisstatistik | 154 ms → 182 ms | 36,4 ms → 42,9 ms |
| Q2, günstigster Lieferant | zweimal >45 s → 304 ms | nach Timeout ausgefallen → 27,7 ms |
| Q5, Umsatz regionaler Lieferanten | zweimal >45 s → 342 ms | nach Timeout ausgefallen → 141 ms |
| Q7, Lieferungen zwischen Ländern | zweimal >45 s → 307 ms | nach Timeout ausgefallen → 42,6 ms |
| Q8, Marktanteil | 19,13 s → 274 ms | 64,8 ms → 39,5 ms |
| Q9, Gewinn nach Produkt | 1,47 s → 357 ms | 91,2 ms → 58,7 ms |
| Q19, rabattierter Umsatz | 16,40 s → 246 ms | 15,41 s → 58,3 ms |
| Q20, potenzielle Lieferanten | 519 ms → 472 ms | 35,6 ms → 31,9 ms |
| Q21, Lieferanten mit verspäteten Aufträgen | Heap erschöpft → 1,11 s | Heap erschöpft → 365 ms |

Q13, Q15 und Q18 scheiterten zuvor am vom JDBC-Adapter erzeugten SQL. Q17 gab bei einer leeren Summe eine numerische Null zurück. Alle vier liefern jetzt die Referenzwerte. Für die acht auf dem Ausgangsstand fehlgeschlagenen Abfragen wird kein Beschleunigungsfaktor angegeben. [Status, Zeiten und Fehlergründe aller 22 Abfragen](results/tpch-queries.csv)

Für die **14 auf beiden Ständen korrekten Abfragen** sank die Summe der Mediane beim ersten Aufruf von **39,895 auf 3,627 s (−90,91 %)**. Für Wiederholungen sank sie von **15,857 auf 0,453 s (−97,14 %)**. Die Summen gewichten jede Abfrage einmal und stammen aus Einzelabfragen auf frischen Servern. Die vorherige Vergleichsreihe ohne die Q19-Änderung ergab kalt −43,62 % und warm +2,17 %. In jener Reihe beanspruchte Q19 über 97 % der warmen Zeit. Die größte relative Laufzeitzunahme der Abschlussreihe betraf kalt Q1 (154 ms → 182 ms, +18,57 %) und warm Q22 (19,6 ms → 23,3 ms, +18,60 %). [Messreihen und Einzelwerte](tpch.md)

## Ergänzender Vergleich bei SF 1

Bei hundertfacher Skalierung enthalten die acht Tabellen **8.661.245 Zeilen**, darunter 6.001.215 Auftragspositionen. Für Q19 brauchte der Endstand **6,913 s** bis zur geprüften Umsatzsumme von **3.083.843,0578**. Der Ausgangsstand überschritt auf einem ebenfalls frisch geladenen Server die Frist von 90 s. Für Q5 erreichten **beide** Stände diese Frist. Die kürzere Laufzeit von Q5 bei SF 0,01 ließ sich bei SF 1 damit nicht belegen.

Q1 und Q6 lieferten auf beiden Ständen jeweils dreimal die Referenzwerte. Der Median der beiden Wiederholungen sank bei Q1 von 2,129 auf 2,083 s, bei Q6 von 785 auf 766 ms. Für diese beiden Kontrollen wurde ein Serverpaar verwendet. Die ausgewählten vier Abfragen ergänzen die vollständige 22er-Reihe bei SF 0,01. Wegen eines Heapfehlers beim ersten Import mit 12 GiB nutzten alle gewerteten SF-1-Server 24 GiB. [SF-1-Daten, Ergebnisse und Reproduktion](tpch-sf1.md)

Die TPC-C- und TPC-H-Lasten sind interne Entwicklungsbenchmarks über einen JDBC-Client. Die Messungen erfüllen die Voraussetzungen für offizielle tpmC- oder QphH-Angaben nicht.

## Was die Änderungen bewirken

| Bereich | Änderung | Messung oder Ergebnisprüfung |
|---|---|---|
| Vorbereitete SELECTs über Prism | Für unterstützte Abfragen speichert das PreparedStatement eine private Kopie des ungeprüften SQL-Syntaxbaums. Jede Ausführung erhält eigene Knoten und validiert Namen und Typen erneut im aktuellen Katalog. | 12 der 17 beobachteten SELECT-Signaturen nutzen diesen Pfad. Sie standen für 9.589 von 10.526 Leseaufrufen (91,1 %), einschließlich aller Artikel- und Lagerabfragen. Ein Regressionstest wechselt Parameter, schreibt Daten, führt einen Rollback durch und benennt die abgefragte Spalte um. [Abdeckung](results/tpcc-syntax-coverage.csv) |
| SQL-Parser | Bei Spaltenlisten und WHERE-Klauseln erkennt die JavaCC-Vorausschau einen gewöhnlichen Bezeichner direkt. Andere Ausdrücke durchlaufen die vollständige Vorausschau. | 19 SELECT-Texte aus den fünf Prozeduren, je 1.900 Parse-Vorgänge pro Stichprobe. Drei JVM-Paare auf dem ARM64-Host, identische Prüfsumme über die zurückgegebenen SQL-Bäume. Median der Prozessmediane 35,35 → 31,26 µs pro Parse (−11,6 %). [Messaufbau und 42 Einzelmessungen](tpcc-parser.md) |
| Planerinitialisierung und Zeilentypen | Der Planer registriert seine Regeln mit einem Namensindex und überspringt eine zunächst leere Unterklassensuche. Die Typfabrik materialisiert Feldlisten erst für einen neu gespeicherten Typ. | 125 identische Regeln je neuem Planer, 13,46 → 9,74 µs und 51.224 → 34.744 Byte je Aufbau. Ein vorbereiteter Warehouse-SELECT machte die wiederholten Typ- und Parser-Allokationen im JFR-Profil sichtbar. [Planermessung](results/tpcc-planner.csv) |
| Join-Reihenfolge | Volcano hält Regelanwendungen nach Priorität geordnet. Ab fünf Joins bündelt Polypheny die Joins mit dem vorhandenen MultiJoin-Planer. Die physische Planung berücksichtigt weiter die registrierten Adapterregeln. | Die geordnete Warteschlange allein ließ Q2, Q5 und Q7 im Zwischenlauf noch über die 45-Sekunden-Grenze laufen. Mit heuristischer Join-Reihenfolge lieferten alle drei ihre Referenzzeilen. Prüffälle decken NULL-erweiterte Outer-Joins, wiederholte Tabellen und Spalten aus verschiedenen Unterabfragen ab. |
| Join-Schlüssel in OR-Bedingungen | Der Planer erkennt eine Gleichheit zwischen den beiden Join-Seiten, wenn sie in jedem Zweig eines deterministischen Filters über einem kartesischen Inner Join vorkommt. Die ursprüngliche Bedingung prüft die Treffer weiterhin. | In der isolierten Q19-Reihe mit zwei Serverpaaren und unveränderter SQL sank der erste Aufruf von 21,368 auf 0,343 s (62,23×), die Wiederholung von 21,081 auf 0,091 s (231,72×). Alle acht Ausführungen lieferten denselben Umsatz. Tests prüfen fehlende gemeinsame Schlüssel, NULL und Duplikate. [Einzelmessungen](results/tpch-q19-samples.csv) |
| Korrelierte Unterabfragen | Unter einem DISTINCT der Korrelationswerte genügt eine Zeile jedes kartesischen Faktors, der keine ausgegebene Spalte liefert. Leere Faktoren bleiben leer. | Bei Q21 enthielt der ursprüngliche Plan zwei Produkte von jeweils 25 × 100 × 60.175 × 15.000 möglichen Zeilen. Die Referenz erwartet eine Zeile. Mit dem ursprünglichen Plan ging der Heap zur Neige. [TPC-H-Messwerte](results/tpch-queries.csv) |
| Geschachtelte und leere Aggregate | Der JDBC-Adapter vergibt Aliasse auch für generierte Ausgabespalten. Äußere Abfragen können dadurch die Spalte der richtigen Unterabfrage verwenden. Enumerable-Aggregate liefern bei leerer Eingabe einen typisierten NULL-Wert für nullable Aggregate. | Q13, Q15 und Q18 laufen mit ihren ursprünglichen Aggregatausdrücken. Q17 liefert auf SF 0,01 für die leere Summe SQL-NULL. Jede Ausgabe wurde mit DuckDB verglichen. |

Der TPC-C-Zwischenstand mit Parser-, Typ- und Planeränderungen erreichte in vier Prozesspaaren 128,78 → 127,55 Commits/s (−0,95 %). Erst nach der Wiederverwendung des vorbereiteten Syntaxbaums lag der Gesamtdurchsatz in allen vier Paaren über dem Ausgangsstand. Die absoluten Basisraten stammen aus getrennten Messreihen. [Zwischenstände und Transaktionszeiten](tpcc.md)

## Stände und Reproduktion

| | Ausgangsstand | Nach den ersten Optimierungen | Mit der zusätzlichen Q19-Änderung |
|---|---|---|---|
| Git | `427f3d898fa86c52c84420a97825afcbe2a55a1b` | `f9b5d86723a0bd62e96b0c33f255b6f4f8bb642a` | `6f2851973a6b228f9628aac51f999ab21dcb7acf` |
| Gemessenes DBMS-JAR, SHA-256 | `623aad44ab335bfa009050f4e345f07b3aa814394eb3dfbb8ad1f487dc881f5b` | `560ca35d0eff0d01e6e374e7d09710d04f6be8a3000f6b1f9e7bf76f0615d618` | `f76371333b97a6d31a2b689afa076382c5116c7b2f66f842e452f754d86f1801` |

Die Treiber starten frische Polypheny-Instanzen mit HSQLDB als Standardstore. Gemessen wurde unter Linux/arm64 mit Temurin 17.0.21+9 und Polypheny-JDBC 3.1 am 3. Dezember 2026. Beide Varianten verwenden jeweils denselben Datensatz, Client, SQL-Text, Indexbestand und Heap. Ladezeit und externe Ergebnisprüfung liegen außerhalb der angeführten Zeiten. Die Anleitungen enthalten die exakten Datenquellen, Prüfsummen und Startbefehle. [TPC-C reproduzieren](tpcc.md) · [TPC-H reproduzieren](tpch.md)

Die Gradle-Prüfung mit Java 17, UTC und HSQLDB umfasste 685 Fälle aus Core, SQL-Parser, Volcano, DBMS-Planer, JDBC-Prepared-Statements, SELECT und GROUP BY. 681 bestanden, 4 wurden übersprungen.
