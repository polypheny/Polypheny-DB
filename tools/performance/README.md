# Performance-Auswertung für Polypheny-DB

Die [TPC-C- und TPC-H-Auswertung](tpc/README.md) misst den Durchsatz vollständiger Transaktionen und die Laufzeiten der analytischen Abfragen auf dem Stand nach Runde sieben. Die Ergebnisse enthalten Zwischenstände, geprüfte Resultate und Rohmessungen.

Die anschließende [Untersuchung von Q5, StockLevel und Delivery](tpc/blockers/README.md) misst Änderungen an der Join-Reihenfolge, der Indexnutzung und der Vorbereitung von Schreibanweisungen.

Die Runden zwei bis sieben ergänzen jeweils zehn Verbesserungen und messen sie gegen den Stand der vorangegangenen Runde. [Runde zwei](round-two/README.md) · [Runde drei](round-three/README.md) · [Runde vier](round-four/README.md) · [Runde fünf](round-five/README.md) · [Runde sechs](round-six/README.md) · [Runde sieben](round-seven/README.md)

Gemessen am 2. Dezember 2026 gegen `44789d3858e68aab8526cda0eb634e1464b0a1e4`. Die Untersuchung umfasst Abfrageplanung, SQL-Filter, Graphtraversierung, Binärserialisierung und den File-Adapter. Die fünf Fälle wurden bei der Quellcodeanalyse anhand wiederholter Arbeit in Schleifen und entlang regulärer Ausführungspfade ausgewählt. Für die Priorität in einer konkreten Installation fehlen Abfragehäufigkeiten, Datenverteilung und Adapteranteile.

## Ergebnis je Maßnahme

Jede Zeile zeigt die Laufzeit für den angegebenen Arbeitsumfang. Der Faktor ist die Zeit des Ausgangsstands geteilt durch die Zeit des geänderten Stands. Die Heap-Spalte gibt die vom ausführenden Thread während eines Durchlaufs allozierten Megabyte an (1 MB = 1.000.000 Byte).

| Arbeitsumfang je Durchlauf | Vorher | Nachher | Faktor | Heap vorher → nachher |
|---|---:|---:|---:|---:|
| 8 Dokumente mit je 8 Feldern binär kodieren | 1,370 ms | 0,074 ms | 18,61× | 272,01 → 16,02 MB |
| 24-mal den kürzesten gerichteten Zyklus ab demselben Knoten suchen | 7,593 ms | 0,520 ms | 14,60× | 25,37 → 2,30 MB |
| 2 von 16 Spalten für 256 Zeilen aus dem File-Adapter lesen | 56,721 ms | 7,298 ms | 7,77× | 6,64 → 0,98 MB |
| 64 Projektionen mit je 128 Spalten über `AlgBuilder.project` planen | 3,820 ms | 0,586 ms | 6,52× | 10,33 → 4,32 MB |
| 65.536 Zeichenketten mit einem festen SQL-`LIKE`-Muster filtern | 11,202 ms | 3,722 ms | 3,01× | 106,95 → 15,20 MB |

- **Binärserialisierung.** Der Standardencoder reservierte auch für jeden Dokumentenschlüssel und jeden skalaren Wert den konfigurierten Puffer von standardmäßig 2.000.000 Byte. Bekannte Skalartypen bekommen jetzt einen kleinen Puffer. Für Strings bestimmt die UTF-16-Länge eine sichere Obergrenze für die UTF-8-Kodierung. Die konfigurierte Maximalgröße gilt weiterhin. Der Dokumentencoder selbst verwendet den großen Puffer, daher fallen im Test noch rund 16 MB an. [PolyValue.java](../../core/src/main/java/org/polypheny/db/type/entity/PolyValue.java)
- **Graphtraversierung.** Die Suche nach einem nichtleeren gerichteten Zyklus startete eine Breitensuche je möglicher erster Kante. Jetzt erkennt eine einzige Breitensuche die erste Rückkehr zum Start. Das hilft insbesondere, wenn mehrere Zweige wieder zusammenlaufen. Der Testgraph hat 32 solcher Zweige und einen gemeinsamen Rückweg. Der kürzeste Zyklus umfasst 131 Kanten. Für ungerichtete Beziehungen bleibt die gesonderte Prüfung auf Wiederverwendung einer Kante erforderlich. [PolyGraph.java](../../core/src/main/java/org/polypheny/db/type/entity/graph/PolyGraph.java)
- **File-Adapter.** Ein projiziertes `SELECT` liest und dekodiert die Spalten aus Projektion und Filter. Im Test sind das 512 Spaltendateien gegenüber 4.096 zuvor. Bei älteren Zeilen mit leeren oder fehlenden Spaltendateien prüft der Adapter bei Bedarf, ob eine andere Spalte die Existenz der Zeile belegt. Der Benchmark prüft zusätzlich eine Literalprojektion und einen Filter auf einer weiteren Spalte. [FileEnumerator.java](../../plugins/file-adapter/src/main/java/org/polypheny/db/adapter/file/FileEnumerator.java)
- **Projektionsplanung.** Beim Zusammenführen breiter Projektionen forderte der Planer für mehrere Ausgabespalten dieselbe vollständige Feldnamensliste an. Ein fester Zeilentyp erzeugt die Liste jetzt beim ersten Zugriff und verwendet sie erneut. Bis dahin kostet die Änderung ein Referenzfeld. Dynamische Zeilentypen verwalten ihre veränderlichen Feldnamen weiterhin selbst. [AlgDataTypeImpl.java](../../core/src/main/java/org/polypheny/db/algebra/type/AlgDataTypeImpl.java)
- **SQL-Filter.** In der lokalen Ausführung übersetzte und kompilierte `Functions.like` das Muster für jede Zeile. Jetzt hält jeder ausführende Thread höchstens ein kompiliertes Muster vor, einschließlich seines Escape-Zeichens. Ein Muster wird beim zweiten aufeinanderfolgenden Auftreten gespeichert. Die Grenze liegt bei 4.096 UTF-16-Codeeinheiten. Der Test verwendet `order-%-done` mit 16.384 Treffern. An einen externen Store delegierte Filter werden von dessen Implementierung ausgeführt. [Functions.java](../../core/src/main/java/org/polypheny/db/functions/Functions.java)

## Messverlauf und Kontrollfälle

Zwei Durchläufe des unveränderten Codes dienten zuerst als Plausibilitätskontrolle. Eine frühe Fassung mit einem gemeinsamen `LIKE`-Cache brauchte bei einem neuen Muster je Zeile 14,92 gegenüber 9,67 ms. Das vorzeitige Anlegen der Namensliste verteuerte die Konstruktion von 512 breiten Zeilentypen von 2,20 auf 2,62 ms. Diese Zwischenmessungen mit vier Aufwärmdurchläufen führten zur Speicherung wiederkehrender Muster pro Thread und zur verzögerten Erzeugung der Feldnamensliste.

Anschließend wurde jede Maßnahme separat auf dem Ausgangsstand gebaut. Mit je einer frischen JVM pro Seite ergaben sich Faktoren von **18,75×** für die Serialisierung, **15,07×** für die Zyklensuche, **8,75×** für die Dateiprojektion, **6,02×** für die Planerprojektion und **3,04×** für `LIKE`. Die Haupttabelle zeigt den danach erneut gemessenen Stand mit allen fünf Änderungen. [Einzelmessungen](single-change.csv) · [Messwerte des Gesamtstands](samples.csv)

| Kontrollfall im Gesamtstand | Vorher | Nachher | Einordnung |
|---|---:|---:|---|
| Eigenes `LIKE`-Muster pro Zeile, 65.536 Muster | 10,080 ms | 10,334 ms | 2,5 % längere Laufzeit bei gleicher Allokation. Die JVM-Mediane beider Varianten überlappen. |
| 512 neue Typen mit 128 Spalten, Zugriff nur über IDs | 0,803 ms | 0,699 ms | Beide Varianten allozieren 7,38 MB. Dieser Pfad erzeugt keine Namensliste. |
| 1.024 Projektionen mit je 4 Spalten | 0,677 ms | 0,468 ms | Auch bei schmalen Projektionen sinkt die Laufzeit. |

## SQL-Abfrage über JDBC und Prism

Eine eigene Testinstanz pro Messreihe erhielt eine Tabelle mit 256 Zeilen und 16 ganzzahligen Spalten im File-Adapter. Gemessen wurde `SELECT c15, c0 FROM benchscan` vom JDBC-Aufruf bis zum Schließen des vollständig gelesenen Resultsets. Jeder Aufruf prüfte 256 Wertepaare und die Prüfsumme 1.048.320. Tabellenaufbau, Datenimport und Serverstart lagen außerhalb der Messung.

Mit zwei vollständig aus den jeweiligen Quellständen gebauten DBMS-JARs sank die Latenz von **20,08 auf 7,97 ms** pro Abfrage. Das entspricht **60,3 % weniger Wartezeit** oder einem Faktor von **2,52×**. Die beiden JVM-Mediane lagen vor der Änderung bei 19,51 und 20,65 ms, danach bei 8,09 und 7,84 ms. Alle 44 Abfragen einschließlich der Aufwärmläufe lieferten die erwarteten Ergebnisse. [JDBC-Messwerte der vollständigen Builds](jdbc/full-build.csv)

Im separaten Vergleich mit demselben lokalen DBMS-Bundle vom 30. November und ausschließlich ausgetauschten File-Adapter-Klassen sank die Latenz von **19,83 auf 7,93 ms** (2,50×). Dieser Lauf isoliert den Beitrag des Adapters bis zum Client. Beide JDBC-Vergleiche verwendeten Linux/arm64 in Docker, einen File-Store, den JDBC-Treiber 3.1 und eine lokale Prism-Verbindung. Der Lauf mit den vollständigen Builds verwendete Temurin 17.0.21+9. Jede Variante lief zweimal mit frischem Server und Client, in der Reihenfolge Ausgangsstand, Änderung, Änderung, Ausgangsstand. Pro JVM gab es vier Aufwärm- und sieben Messdurchläufe. [JDBC-Einzelmessungen des Adapters](jdbc/samples.csv)

## Korrektheit

Die Core-Suite, die File-Adapter-Suite, die 20 vorhandenen DBMS-Serialisierungstests und drei SQL-Integrationstests für `LIKE` und `NOT LIKE` liefen durch. Insgesamt bestanden **279 Tests**, zwei Core-Tests waren übersprungen. Die Prüfung umfasst die Byteausgabe des Binärencoders, benutzerdefinierte Encoder, Escape-Zeichen und den Vergleich der kürzesten Graphpfade mit vollständig enumerierten Pfaden. Die fünf Benchmarks prüfen ihre Ergebnisse zusätzlich zwischen den Revisionen. [Binärencoder-Test](../../core/src/test/java/org/polypheny/db/type/entity/PolyValueBinaryEncodingTest.java) · [Graphpfad-Test](../../core/src/test/java/org/polypheny/db/type/entity/graph/PolyGraphShortestPathTest.java)

## Durchführung und Reproduktion

Die Operator-Benchmarks liefen seriell unter macOS 27.2 auf arm64 mit Temurin 17.0.16+8 und 512 MiB festem Java-Heap. Beide Revisionen verwenden denselben Benchmarkcode, deterministische Eingaben und eine geprüfte Ergebnis-Prüfsumme. Die Vergleichs-JVMs laufen in eigenen temporären Verzeichnissen. Datenaufbau und Klasseninitialisierung liegen vor der Messung. Beim File-Scan ist der Dateisystem-Cache durch die Aufwärmläufe warm.

Pro Variante und Lastfall wurden drei JVMs gestartet. Jede JVM lief mindestens vier Aufwärmdurchläufe und mindestens 500 ms warm. Es folgten sieben Einzelmessungen. Die Haupttabelle nennt den Median der drei JVM-Mediane. Die Varianten wechselten je JVM-Paar ihre Startreihenfolge. Die Werte beschreiben Einzelabfragen und Operatoren unter dieser Last. Für den Gesamtdurchsatz unter paralleler Produktionslast wäre ein repräsentativer Abfragemix nötig.

Aus dem geänderten Checkout mit JDK 17 in `JAVA_HOME` und Python 3 lassen sich die fünf Fälle und drei Kontrollen erneut messen. `compare.py` baut beide Checkouts mit ihrem Gradle-Wrapper und schreibt die Rohdaten an den angegebenen Pfad.

```sh
basis=$(mktemp -d)
git archive 44789d3858e68aab8526cda0eb634e1464b0a1e4 | tar -x -C "$basis"
kandidat=$(mktemp -d)
git archive cb9453a36006f080878af0b13dfce4e2194fc241 | tar -x -C "$kandidat"
python3 "$kandidat/tools/performance/compare.py" "$basis" "$kandidat" /tmp/polypheny-samples.csv \
    --cases encode cycle file project like like-varying project-cold project-narrow
```

Für einen gezielten Nachtest akzeptiert `--cases` auch einzelne Namen. `--skip-build` verwendet die bereits erzeugten Klassenpfade. Zum Reproduzieren einer Einzeländerung wird auf einer separaten Kopie der Basis nur die zugehörige Produktänderung angewandt, danach wird sie mit `--forks 1 --cases <Name>` gegen die Basis verglichen. Die Gradle-Aufgabe in [classpath.gradle](classpath.gradle) stellt die Laufzeitabhängigkeiten der jeweils gemessenen Revision bereit.

Für den JDBC-Test in beiden Checkouts jeweils `./gradlew -PwithoutpullingUi=true :dbms:shadowJar` bauen. Jede Server-Instanz mit eigenem `POLYPHENY_HOME` und Arbeitsverzeichnis starten. Auf der leeren Testinstanz erzeugt der Client die Tabelle `benchscan` und entfernt sie nach dem Lauf.

```sh
java -jar /pfad/zum/dbms-0.10.1-SNAPSHOT.jar -mode TEST -daemon -memoryCatalog -noAutoDocker -defaultStore file
```

Den Client aus einem zweiten Terminal aufrufen. Optional akzeptiert er eine JDBC-URL als letztes Argument. [JDBC-Testtreiber](jdbc/FileJdbc.java)

```sh
java -cp /pfad/zum/polypheny-jdbc-driver-3.1.jar tools/performance/jdbc/FileJdbc.java
```
