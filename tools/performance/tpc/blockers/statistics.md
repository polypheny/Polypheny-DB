# Zeilen- und Aufrufzähler bei parallelem Monitoring

Ein Planprotokoll der SF1-Basis meldete 279.648 Zeilen für ORDERS und 5.337.919 für LINEITEM. Geladen und über SQL bestätigt waren 1.500.000 und 6.001.215 Zeilen. Die folgende Prüfung zeigt, wie die Tabellenstatistik Zähler verlieren konnte. Wie stark die Abweichungen die Laufzeit einer bestimmten TPC-H-Abfrage beeinflussten, bleibt offen.

`setIndexSize` entfernte eine vorhandene Statistik, bevor es die alte und neue Zeilenzahl verglich. Bei identischen Werten verschwand die gesamte Tabellenstatistik. Bei abweichenden Werten las der Code den gerade entfernten Eintrag erneut und löste eine `NullPointerException` aus. Bei konkurrierenden Monitoring-Ereignissen konnten mehrere Schreiber außerdem denselben alten Zeilen- oder Aufrufzähler lesen und anschließend Änderungen überschreiben.

Der Manager verarbeitet jeden solchen Lese- und Schreibvorgang jetzt atomar für die jeweilige Tabellen-ID. Die Anlage einer Statistik durch Spaltenanalysen bewahrt ebenfalls einen bereits vorhandenen Eintrag. Der Planer braucht nur einen Map-Zugriff für die Zeilenzahl. Die beiden veränderlichen Felder für Zeilenzahl und Aufrufstatistik sind `volatile`, damit bereits gehaltene Tabellenreferenzen die veröffentlichten Werte lesen können. Der bestehende Zähler für UPDATE erhöht weiterhin sowohl den UPDATE- als auch den SELECT-Wert. [Statistikmanager](../../../../monitoring/src/main/java/org/polypheny/db/monitoring/statistics/StatisticsManagerImpl.java) · [Tabellenstatistik](../../../../monitoring/src/main/java/org/polypheny/db/monitoring/statistics/StatisticTable.java)

## Vorher und nachher

Dieselben Methodenaufrufe liefen direkt gegen die beiden Server-JARs mit Temurin 17.0.16+8 auf macOS/arm64. Für den ersten Fall meldete der Test nach einer Indexgröße von 12 und einer SELECT-Operation erneut eine Größe von 12. Für den zweiten Fall meldete er eine Größe von 80 nach einer UPDATE-Operation und vier eingefügten Zeilen. In drei weiteren Durchläufen starteten für je eine neue Tabellen-ID acht Threads gemeinsam. Jeder Thread meldete 1.000-mal nacheinander eine eingefügte Zeile, einen INSERT-Aufruf und einen SELECT-Aufruf. Alle Threads beendeten ihre Schleifen. Die Reihenfolge zwischen Threads hängt vom Scheduler ab.

| Fall | Erwarteter Wert | Vorher | Nachher |
|---|---:|---:|---:|
| Unveränderte Indexgröße | 12 | Eintrag fehlt | 12 |
| Neue Indexgröße | 80 | NullPointerException | 80 |
| Eingefügte Zeilen, drei Durchläufe | je 8.000 | 3.885 / 1.098 / 7.823 | 8.000 / 8.000 / 8.000 |
| INSERT-Aufrufe, drei Durchläufe | je 8.000 | 288 / 1.133 / 1.103 | 8.000 / 8.000 / 8.000 |
| SELECT-Aufrufe, drei Durchläufe | je 8.000 | 287 / 1.135 / 1.105 | 8.000 / 8.000 / 8.000 |

Das Ausgangs-JAR hatte SHA-256 `fce43067d0170f5725eda400329836465b7257a60f7f5bfb4227272269da1b3a`, das JAR mit korrigierten Zählern `acae9c4a4b7437486230beb8a1aa246922489f666159ddc5f81a66ab26b3d1d3`. Der reguläre Regressionstest prüft zusätzlich den Erhalt der Aufrufzähler beim Neusetzen der Zeilenzahl, DELETE bis auf null Zeilen und TRUNCATE. Alle drei Testfälle bestanden im finalen Build. [Regressionstest](../../../../dbms/src/test/java/org/polypheny/db/statistics/TableStatisticsCounterTest.java)

```sh
./gradlew -PwithoutpullingUi=true :dbms:test --tests org.polypheny.db.statistics.TableStatisticsCounterTest
```
