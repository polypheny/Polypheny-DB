# Vorbereitete Änderungen in TPC-C Delivery

Delivery führt pro Transaktion in zehn Distrikten je ein DELETE und drei UPDATEs mit gebundenen Parametern aus. Im aufgezeichneten Lauf mit 32 Delivery-Transaktionen ergaben sich 1.280 Aufrufe dieser vier SQL-Texte. Sie belegten zusammen 580 ms innerhalb von JDBC-`executeUpdate`, einschließlich Ausführung im Store und Transport. Die vorangegangene TPC-C-Reihe hatte für die gesamte Delivery-Transaktion eine um 2,92 % höhere mittlere Latenz gemessen. Die Profilierung erlaubt keine Zuordnung dieses Unterschieds allein zum Parser. [JDBC-Profil](../results/tpcc-jdbc-profile.csv) · [Vorherige TPC-C-Reihe](../tpcc.md)

Der indizierte Prism-Prepared-Statement-Pfad kann jetzt beim Vorbereiten auch die Syntax einfacher UPDATEs und DELETEs behalten. Jede Ausführung erhält einen eigenen Baum mit neu angelegten Identifiern, Operandenlisten, Aufrufen und Parameterknoten. Der Validator ergänzt den internen Quell-SELECT separat für die jeweilige Transaktion. Numerische Literale behalten Präzision und Skala. Zuweisungen mit Addition und Subtraktion sowie einfache Vergleiche werden unterstützt. Bei nicht unterstützten Ausdrücken, etwa allgemeinen Funktionsaufrufen oder mehreren Statements, verwendet der Server weiter den Parser. Der JDBC-Test prüft wiederholte Ausführungen mit wechselnden Werten, Rollback und anschließenden Commit. Der Parser-Test verändert Identifier, Literaloperanden und den erzeugten Quell-SELECT einer Ausführung und prüft die nächste Kopie. [SQL-Prozessor](../../../../plugins/sql-language/src/main/java/org/polypheny/db/sql/SqlProcessor.java) · [Parser-Test](../../../../plugins/sql-language/src/test/java/org/polypheny/db/sql/language/parser/SqlParserTest.java) · [JDBC-Test](../../../../dbms/src/test/java/org/polypheny/db/jdbc/JdbcPreparedStatementsTest.java)

## Isolierte Messung

| Je Änderungsstatement | Bisheriger Syntaxpfad | Mit Syntaxvorlage | Änderung |
|---|---:|---:|---:|
| Laufzeit | 36,405 µs | 1,680 µs | −95,4 % |
| Allokation im aufrufenden Thread | 106.202 Bytes | 3.110 Bytes | −97,1 % |

Die Probe entnimmt der OLTPBench-Prozedur die vier Original-SQL-Texte. Vor der Messung prüft sie deren wiedergegebene Syntax gegen den frisch geparsten Referenzbaum. Auf der Basis verwendet sie den regulären Pfad zum Aufteilen und Parsen der SQL. Der Kandidat erzeugt für alle vier Texte je Ausführung eine frische Kopie. Pro JVM gab es sechs Aufwärm- und sieben Messfenster mit je 1.024 Statements. Die Zahlen sind die Mediane der drei Prozessmediane je Stand, die Reihenfolge der Paare war AB, BA, AB. Die Zeit umfasst ausschließlich die Bereitstellung des Syntaxbaums. Validierung, Planung, Sperren, Ausführung im Store und Netzwerk sind Teil der separat gemessenen Transaktion. [42 Messfenster](results/delivery-dml.csv) · [Probe](DeliveryDmlProbe.java)

## Reproduktion

Die Befehle laufen vom Repository-Stamm. `work`, `lib`, `$work/client/classes`, JDK 17 und der OLTPBench-Quellstand stammen aus der TPC-C-Vorbereitung. Der Basisserver entspricht `6f2851973a6b228f9628aac51f999ab21dcb7acf` (gemessenes JAR mit SHA-256 `f76371333b97a6d31a2b689afa076382c5116c7b2f66f842e452f754d86f1801`). Der nächste Commit `96b9fd4f541223d8201a0033332395bcb68aa897` ergänzte den vorherigen Messbericht. Für den Kandidaten wird ausschließlich die neue Klasse `SqlProcessor` vor denselben Plugin- und Server-Klassenpfad gesetzt. Ihre Quelldatei hatte bei der Messung SHA-256 `2ef9037d3347f742b721ae5c5d339fca4a8dd6dd408ea0f7c32abcc8a974ae25`. [Vorbereitung des Clients und der Abhängigkeiten](../tpcc.md)

```sh
git worktree add --detach "$work/dml-base" 6f2851973a6b228f9628aac51f999ab21dcb7acf
(cd "$work/dml-base" && ./gradlew -PwithoutpullingUi=true :dbms:shadowJar)
jar="$work/dml-base/dbms/build/libs/dbms-0.10.1-SNAPSHOT.jar"
dml="$work/dml-probe"
mkdir -p "$dml/plugin" "$dml/candidate" "$dml/probe"
unzip -p "$jar" 'plugins/plugin-sql-language-*.zip' > "$dml/sql.zip"
unzip -q "$dml/sql.zip" -d "$dml/plugin"
lombok="$work/lombok-1.18.36.jar"
curl --fail --location https://repo.maven.apache.org/maven2/org/projectlombok/lombok/1.18.36/lombok-1.18.36.jar -o "$lombok"
echo "73b6b05b6a2d365b700bab08d30f94de9d336490bc0acce5b6181fef48cbf18e  $lombok" | shasum -a 256 -c -
base_cp="$dml/plugin/classes:$dml/plugin/lib/*:$jar:$work/client/classes:$lib/*"
"$JAVA_HOME/bin/javac" -processorpath "$lombok" -cp "$base_cp:$lombok" -d "$dml/candidate" \
    plugins/sql-language/src/main/java/org/polypheny/db/sql/SqlProcessor.java
"$JAVA_HOME/bin/javac" -proc:none -cp "$base_cp" -d "$dml/probe" tools/performance/tpc/blockers/DeliveryDmlProbe.java

run_dml() {
    dml_cp="$dml/probe:$base_cp"
    templates=0
    if [ "$2" = after ]; then dml_cp="$dml/candidate:$dml_cp"; templates=4; fi
    POLYPHENY_HOME="$dml/home" "$JAVA_HOME/bin/java" -Xms256m -Xmx256m -XX:ActiveProcessorCount=2 \
        -cp "$dml_cp" com.oltpbenchmark.api.DeliveryDmlProbe "$templates" > "$dml/$1-$2.csv"
}
run_dml 1 before
run_dml 1 after
run_dml 2 after
run_dml 2 before
run_dml 3 before
run_dml 3 after
```

Der Kontrolllauf verwendete Temurin 17.0.16+8 auf macOS/arm64. Die Ausgabe enthält Fensternummer, Anzahl der Statements, Nanosekunden und Bytes je Statement sowie die Zahl unterstützter Vorlagen. Die Fenster 0 bis 6 werden ausgewertet.
