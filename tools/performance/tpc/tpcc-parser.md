# Parserzeit für 19 SELECT-Anweisungen aus TPC-C

Im isolierten Vergleich sank die Zeit pro Aufruf von `SqlProcessor.parseSingle` von **35,353 auf 31,265 µs** (−11,6 %). Jeder Wert ist der Median der drei Prozessmediane. Gemessen wurde das Parsen eines SQL-Texts einschließlich Erzeugen des Syntaxbaums und Lesen der Statement-Art. [Messwerte aller Fenster](results/tpcc-parser.csv) · [Java-Probe](TpccParserProbe.java)

Das Korpus enthält je Zeile eine parametrisierte Anweisung aus Delivery, NewOrder, OrderStatus, Payment oder StockLevel. Zwei gemeinsam verwendete Kundenabfragen kommen in zwei Prozeduren vor. Alle 19 Zeilen gehen in Originalreihenfolge und mit gleichem Gewicht in jedes Fenster ein. Für das Einzelterminalprofil entfallen die `FOR UPDATE`-Klauseln. SHA-256 der Korpusdatei ist `0a6c682c6ffb71a888cfe5e2110341986effbebafe88d2105348247e4a662037`. [Gemessenes Korpus](tpcc-parser.sql) · [Gepinnte OLTPBench-Prozeduren](https://github.com/polypheny/OLTPBench/tree/14decff7b24779376d49e0bddee60ee2100e1651/src/com/oltpbenchmark/benchmarks/tpcc/procedures)

## Reproduktion

Die Befehle laufen vom Repository-Stamm mit Bash, JDK 17 und `unzip`. `JAVA_HOME` verweist auf das JDK. `BEFORE_JAR` und `AFTER_JAR` sind die absoluten Pfade zu den beiden gebauten DBMS-Distributionen. Der ursprüngliche Lauf verwendete Temurin 17.0.16+8 auf macOS/arm64. [Revisionen und Buildbefehle](tpcc.md#vorbereitung)

```bash
set -eu
probe=$(mktemp -d)
sources="$PWD/tools/performance/tpc"
mkdir -p "$probe/client" "$probe/home"
unzip -p "$BEFORE_JAR" 'plugins/plugin-sql-language-*.zip' > "$probe/before-plugin.zip"
unzip -p "$AFTER_JAR" 'plugins/plugin-sql-language-*.zip' > "$probe/after-plugin.zip"
parser='classes/org/polypheny/db/languages/sql/parser/impl/*.class'
unzip -q "$probe/before-plugin.zip" "$parser" -d "$probe/before"
unzip -q "$probe/after-plugin.zip" 'classes/org/*' -d "$probe/after"
common="$probe/after/classes:$AFTER_JAR"
"$JAVA_HOME/bin/javac" --release 17 -proc:none -cp "$common" -d "$probe/client" "$sources/TpccParserProbe.java"

parse_probe() {
    local variant=$1
    shift
    POLYPHENY_HOME="$probe/home" "$JAVA_HOME/bin/java" -Xms256m -Xmx256m \
        -cp "$probe/client:$probe/$variant/classes:$common" \
        TpccParserProbe "$sources/tpcc-parser.sql" "$@"
}
parse_probe before --check
parse_probe after --check
```

Beide Prüfungen parsen das Korpus einmal und müssen `checksum,1085937786` ausgeben. Die Prüfsumme ist der Java-Listenhash der 19 als Text ausgegebenen Syntaxbäume. Der Klassenpfad lädt zuerst das gewählte generierte Parserpaket. SQL-Prozessor, Kern und Abhängigkeiten stammen für beide Varianten aus dem Kandidatenstand.

```bash
for run in before-1 after-1 after-2 before-2 before-3 after-3; do
    parse_probe "${run%-*}" > "$probe/$run.csv"
done
```

Jeder Prozess führt sechs Aufwärmfenster (−5 bis 0) und sieben Messfenster (1 bis 7) durch. Pro Fenster verarbeitet er das gesamte Korpus 100-mal, insgesamt 1.900 Parseraufrufe. Die vier Ausgabespalten enthalten Fensternummer, Parseraufrufe, Mikrosekunden je Aufruf und die Summe der Statement-Art-Ordinalwerte. Die letzte Spalte muss in jedem Fenster 10.700 ergeben. Für die Auswertung den Median der sieben Messfenster je Prozess und anschließend den Median der drei Prozesswerte je Variante bilden.
