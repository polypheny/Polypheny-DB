# StockLevel auf einem Warehouse

Die teure StockLevel-Anweisung zählt unterschiedliche Artikel der letzten 20 Bestellungen eines Distrikts, deren Lagerbestand unter einem Schwellwert liegt. In zwei früheren JDBC-Profilen brauchten je 32 Aufrufe dieser Anweisung zusammen 391,72 bzw. 448,90 ms. Die vorausgehende Abfrage der nächsten Bestellnummer benötigte für dieselbe Aufrufzahl 37,28 bzw. 54,09 ms. [JDBC-Profil](../results/tpcc-jdbc-profile.csv)

## Was HSQLDB ausgeführt hat

Ein frischer Polypheny-Server lud 100.000 Lagerpositionen und 299.858 Auftragspositionen über den unveränderten OLTPBench-Loader. Der Testclient führte anschließend jede der fünf Prozeduren einmal aus. Polyphenys `Hook.QUERY_PLAN` lieferte das generierte Adapter-SQL. Eine zweite lokale Verbindung zur selben HSQLDB-Instanz prüfte den nativen Zugriffsplan mit `EXPLAIN PLAN FOR`. [Loader, Seeds und Ergebnisprüfung](../TpccJdbc.java)

| Variante | Auszug aus dem HSQLDB-Plan | Ergebnis der Kontrollabfrage |
|---|---|---:|
| Vorher | `tab7` (STOCK), `idx7_8` mit `col65 = ?`, Restfilter auf `col67`. `tab8` (ORDER_LINE), `idx8_9` mit zwei Gleichheiten und Bestellnummernbereich. Der Join liest anschließend zwei `SYSTEM_SUBQUERY`-Eingaben, davon die erste mit `FULL SCAN`. | 13 |
| Flache Kontrollvariante mit STOCK zuerst | `tab7` bleibt die erste Relation. Für jede passende Lagerposition durchsucht `idx8_9` den Distrikt und den Bestellnummernbereich. Die Artikelgleichheit wirkt dort als zusätzlicher Filter. | 13 |
| Flache Variante mit ORDER_LINE zuerst | `tab8` über `idx8_9`, Startbedingungen `col82 = ?`, `col83 = ?`, `col84 >= ?`, Endbedingung `col84 < ?`. Anschließend `tab7` über `idx7_8`, Startbedingungen `col65 = ?` und `col66 = tab8.col86`, Restfilter `col67 < ?`. | 13 |

In der letzten Form greift HSQLDB für jede passende Auftragsposition über den vollständigen Schlüssel aus Warehouse und Artikel auf STOCK zu. Die Kontrollabfrage verwendete Warehouse 1, Distrikt 1, die Bestellnummern 2981 bis 3000 sowie den Schwellwert 15. Die sechs Platzhalter illustrieren die unterschiedliche Reihenfolge in der vorbereiteten Client-Anweisung und im generierten Adapter-SQL.

| Position | OLTPBench-Anweisung | HSQLDB-Anweisung |
|---:|---|---|
| 1 | OL_W_ID = 1 | S_W_ID = 1 |
| 2 | OL_D_ID = 1 | S_QUANTITY < 15 |
| 3 | OL_O_ID < 3001 | OL_W_ID = 1 |
| 4 | OL_O_ID >= 2981 | OL_D_ID = 1 |
| 5 | S_W_ID = 1 | OL_O_ID < 3001 |
| 6 | S_QUANTITY < 15 | OL_O_ID >= 2981 |

Im unveränderten Prozeduraufruf des Smoke-Laufs ergaben die festen Seeds Distrikt 9 und Schwellwert 10. Das StockLevel-Ergebnis war auf beiden Servern 0, die StockLevel-Prüfsumme 38.781. Beide Server endeten mit 30.001 Bestellungen, 30.001 Historienzeilen, 8.991 offenen Bestellungen und 299.870 Auftragspositionen. Die Gegenprobe mit Schwellwert 15 prüft zusätzlich einen positiven Zähler. Die Transaktionszeiten des vollständigen Mixes stehen im [TPC-C-Vergleich](tpcc.md).

## Isolierte Wirkung im Transaktionsmix

Zwei abwechselnde Serverpaare verglichen den Ausgangsserver mit derselben Distribution, in der ausschließlich die drei Klassenfamilien der JDBC-SQL-Übersetzung ersetzt wurden. In jedem Prozess liefen alle fünf Transaktionen. Von vier Aufwärmfenstern und zehn Messfenstern stammen jeweils 40 gewertete StockLevel-Aufrufe. Die Prüfung bestätigte bei identischen Eingaben nach jedem Fenster dieselben Lesesummen und denselben Datenbankzustand.

| Kennzahl | Ausgangsstand | Isolierter Adapterfix | Änderung | Paar 1 | Paar 2 |
|---|---:|---:|---:|---:|---:|
| StockLevel, ms je Versuch | 11,3318 | 1,8698 | −83,50 % | −85,12 % | −81,51 % |
| Delivery, ms je Versuch | 26,2997 | 26,2746 | −0,10 % | −10,45 % | +11,65 % |
| Gesamtdurchsatz, Commits/s | 138,90 | 146,97 | +5,81 % | +15,95 % | −3,14 % |

Die Indexänderung verkürzte die vollständige StockLevel-Transaktion in beiden Paaren. Beim Gesamtdurchsatz wechselte die Richtung. Während der Reihe liefen zeitweise lokale Gradle-Tests. Der Gesamtvergleich wiederholt die Messung mit vier weiteren Serverpaaren. [Alle Transaktionen und Einzelfenster](results/tpcc-stock-only-samples.csv) · [Prüfsummen und Reihenfolge](results/tpcc-stock-only-series.json) · [Gesamtvergleich](tpcc.md)

## Wann Polypheny die SQL-Form verwendet

Die Änderung gilt für HSQLDB und einen relationalen Inner Join aus zwei gefilterten Basistabellen. Eine vorgeschaltete Projektion darf Spalten umbenennen, weglassen oder umordnen. Die Join-Bedingung besteht aus gewöhnlichen Spaltengleichheiten. Genau eine Seite muss ihren gesamten Primärschlüssel durch konstante Filterwerte und die Join-Spalten binden können. Polypheny prüft im Katalog einen physischen Index auf genau diesen Spalten, seine Adapter-ID, seinen physischen Namen und eine einzige Partition. Der logische Primärschlüssel allein genügt im HSQLDB-Store nicht als Nachweis eines physischen Index. Das ausgegebene SELECT behält die ursprüngliche Spaltenreihenfolge und die Aliasse bei. [JDBC-SQL-Übersetzung](../../../../plugins/jdbc-adapter-framework/src/main/java/org/polypheny/db/adapter/jdbc/rel2sql/AlgToSqlConverter.java) · [Regression für Aliasse, Parameter, fehlenden Index, NULL und Outer Join](../../../../dbms/src/test/java/org/polypheny/db/sql/clause/JoinTest.java)

Der Integrationstest bestand auf HSQLDB. Er prüft dieselbe vorbereitete Abfrage vor und nach dem Indexaufbau sowie einen einseitig gefilterten Join und die NULL-Erweiterung eines Left Joins.

```sh
JAVA_TOOL_OPTIONS="-Duser.timezone=UTC -Dstore.default=hsqldb" ./gradlew -PwithoutpullingUi=true :dbms:integrationTests \
    --tests org.polypheny.db.sql.clause.JoinTest.indexedLookupJoinPreservesAliasesBindingsAndNulls
```

## Reproduktion des Plans

Die Variablen `work`, `lib`, `image`, die Clientklassen und der JDBC-Treiber stammen aus der [TPC-C-Vorbereitung](../tpcc.md#vorbereitung) und der [Containerumgebung](../tpcc.md#gepaarte-messung). Der folgende Worktree verwendet den unveränderten Produktstand `6f2851973a6b228f9628aac51f999ab21dcb7acf` und übernimmt für den isolierten Nachherstand die drei beteiligten Produktdateien. Die gemessene Basis-JAR hatte SHA-256 `f76371333b97a6d31a2b689afa076382c5116c7b2f66f842e452f754d86f1801`, die isoliert mit diesen drei Klassenfamilien gepackte JAR `42ae3648c8fdce7b15ca5b96cc109fce28f193b3378723d84268054b2b653819`.

```sh
stock_tree="$work/stock-server"
git worktree add --detach "$stock_tree" 6f2851973a6b228f9628aac51f999ab21dcb7acf
(cd "$stock_tree" && ./gradlew -PwithoutpullingUi=true :dbms:shadowJar)
cp "$stock_tree/dbms/build/libs/dbms-0.10.1-SNAPSHOT.jar" "$work/stock-before.jar"
git -C "$stock_tree" restore --source=54b886b5bd1ffe57c3b86f1e7a316c84c913f679 -- \
    plugins/sql-language/src/main/java/org/polypheny/db/sql/language/SqlDialect.java \
    plugins/hsqldb-adapter/src/main/java/org/polypheny/db/hsqldb/stores/HsqldbSqlDialect.java \
    plugins/jdbc-adapter-framework/src/main/java/org/polypheny/db/adapter/jdbc/rel2sql/AlgToSqlConverter.java
(cd "$stock_tree" && ./gradlew -PwithoutpullingUi=true :dbms:shadowJar)
cp "$stock_tree/dbms/build/libs/dbms-0.10.1-SNAPSHOT.jar" "$work/stock-after.jar"
mkdir "$work/stock-trace"
```

Diesen Einstiegspunkt als `$work/stock-trace/StockTrace.java` speichern. Er gibt das generierte SQL sowie dessen nativen Plan und Ergebnis auf dem geladenen Datenbestand aus. Die Kontrollabfrage belegt dieselben sechs nativen Parameter auf beiden Ständen.

```java
import java.sql.Driver;
import java.util.Properties;
import org.polypheny.db.PolyphenyDb;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.runtime.Hook;

public class StockTrace {
    public static void main(String[] args) throws Exception {
        Hook.QUERY_PLAN.add((String sql) -> {
            if (!sql.contains("\"STOCK_COUNT\"")) return;
            System.out.println("StockLevel SQL " + sql);
            var store = AdapterManager.getInstance().getStores().values().iterator().next();
            var auth = new Properties();
            auth.setProperty("user", "SA");
            auth.setProperty("password", "");
            int[] values = {1, 15, 1, 1, 3001, 2981};
            try {
                var driver = (Driver) Class.forName("org.hsqldb.jdbc.JDBCDriver", true,
                        store.getClass().getClassLoader()).getConstructor().newInstance();
                try (var db = driver.connect("jdbc:hsqldb:mem:" + store.getUniqueName() + ";ifexists=true", auth)) {
                    for (String command : new String[]{"EXPLAIN PLAN FOR " + sql, sql}) {
                        try (var stmt = db.prepareStatement(command)) {
                            for (int i = 0; i < values.length; i++) stmt.setInt(i + 1, values[i]);
                            try (var rows = stmt.executeQuery()) {
                                while (rows.next()) System.out.println("StockLevel check " + rows.getString(1));
                            }
                        }
                    }
                }
            } catch (Exception ex) {
                throw new IllegalStateException(ex);
            }
        });
        PolyphenyDb.main(args);
    }
}
```

```sh
"$JAVA_HOME/bin/javac" -proc:none -cp "$work/stock-before.jar" "$work/stock-trace/StockTrace.java"
sed 's|-jar /inputs/server.jar|-cp /probe:/inputs/server.jar StockTrace|' \
    tools/performance/tpc/tpcc-container.sh > "$work/stock-trace/run.sh"
for variant in before after; do
    mkdir "$work/stock-$variant-log"
    docker run --rm --network none -e POLYPHENY_HOME=/tmp/home \
        -e TPCC_MODE=smoke -e TPCC_WARMUPS=0 -e TPCC_SAMPLES=1 \
        -v "$work/stock-$variant.jar:/inputs/server.jar:ro" -v "$work/jdbc.jar:/inputs/jdbc.jar:ro" \
        -v "$work/client/classes:/inputs/classes:ro" -v "$lib:/inputs/oltp:ro" \
        -v "$work/stock-trace:/probe:ro" -v "$work/stock-$variant-log:/results" \
        "$image" bash /probe/run.sh
    rg 'StockLevel (SQL|check)|^state,' "$work/stock-$variant-log"/{server.log,client.csv}
done
```


Mit den beiden isolierten JARs und dem Client aus der TPC-C-Anleitung lässt sich die Transaktionsmessung wiederholen.

```sh
python3 tools/performance/tpc/tpcc-compare.py "$work/stock-before.jar" "$work/stock-after.jar" \
    "$work/jdbc.jar" "$lib" "$work/client/classes" "$work/stock-pairs" \
    --image "$image" --pairs 2 --warmups 4 --samples 10
```
