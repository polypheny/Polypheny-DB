# TPC-H-Abfragen über Polypheny-JDBC

Der Vergleich führt die 22 TPC-H-Abfragen bei Skalierungsfaktor **0,01** über Prism auf dem HSQLDB-Store von Polypheny aus. DBGEN erzeugt die acht Tabellen. QGEN setzt die dokumentierten Standardparameter ein. DuckDB 1.3.2 berechnet auf denselben Zeilen die erwarteten Ergebnisse für jede Abfrage. Die Auswertung nennt Einzelzeiten, geprüfte Zeilen, SQL-Fehler und Zeitüberschreitungen. Die kleine Datenmenge, ein einzelner Client und die Ausführung ohne Refresh-Streams ergeben einen Entwicklungstest. [TPC-H 3.0.1, insbesondere §2.1.3.5 und §5](https://www.tpc.org/tpc_documents_current_versions/pdf/tpc-h_v3.0.1.pdf)

## Abschlussvergleich aller 22 Abfragen

Der Endstand beantwortete alle **22 von 22 Abfragen** im Profil `comparison` korrekt. Alle 176 Ausführungen stimmten mit DuckDB überein. Die ursprüngliche Basis bestand 14 Abfragen mit 112 gültigen Ausführungen. Für diese 14 Abfragen sank die Summe der kalten Mediane von **39,895 auf 3,627 Sekunden** (11,00-fach, −90,91 %). Die Summe der warmen Mediane sank von **15,857 Sekunden auf 453,26 Millisekunden** (34,98-fach, −97,14 %). Die Auswertung zählt jede Abfrage einmal und hält Zeitüberschreitungen und fehlerhafte Ergebnisse aus beiden Summen heraus. [Einzelwerte und Fehler](results/tpch-queries.csv) · [Rohmessungen](results/tpch-samples.csv) · [Messmanifest](results/tpch-series.json)

| Abfrage | Kalt Basis → Endstand | Warm Basis → Endstand | Befund |
|---|---:|---:|---|
| Q2 | >45 s → 304 ms | — → 28 ms | Basis zweimal im ersten Aufruf abgebrochen. |
| Q5 | >45 s → 342 ms | — → 141 ms | Basis zweimal im ersten Aufruf abgebrochen. |
| Q7 | >45 s → 307 ms | — → 43 ms | Basis zweimal im ersten Aufruf abgebrochen. |
| Q8 | 19,132 s → 274 ms | 64,78 → 39,51 ms | 69,92-fach kalt und 1,64-fach warm. |
| Q9 | 1,473 s → 357 ms | 91,20 → 58,71 ms | 4,13-fach kalt und 1,55-fach warm. |
| Q19 | 16,397 s → 246 ms | 15,411 s → 58,28 ms | 66,56-fach kalt und 264,44-fach warm. |
| Q21 | Heap erschöpft → 1,109 s | Heap erschöpft → 365 ms | Alle acht Ausführungen auf dem Endstand erfolgreich. |

Q13, Q15 und Q18 bestanden auf dem Endstand trotz der SQL-Fehler der Basis. Q17 lieferte das erwartete SQL-NULL. Zusammen mit Q21 ergaben diese fünf Fälle auf der Basis 40 fehlerhafte Ausführungen. Die sechs abgebrochenen Kaltmessungen von Q2, Q5 und Q7 verhinderten zusätzlich jeweils drei warme Ausführungen. Auf beiden Ständen geprüfte Abfragen konnten auch langsamer werden. Warm dauerte etwa Q1 42,91 statt 36,45 ms und Q22 23,27 statt 19,62 ms. Die beiden Serverpaare erfassen die Streuung innerhalb dieses Entwicklungsaufbaus nur begrenzt. [Messwerte je Abfrage](results/tpch-queries.csv)

## Wirkung der zusätzlichen Joinregel auf Q19

Q19 verknüpft LINEITEM und PART. In allen drei Zweigen der ODER-Bedingung steht derselbe Vergleich der beiden Teileschlüssel. Die neue Regel stellt diese Gleichheit direkt für den Join bereit. Die ursprüngliche Bedingung prüft weiterhin alle drei Zweige. Die einzige Änderung am Produktivcode zwischen den zwei gemessenen Commits betrifft diese Regel. [Zwischenstand](https://github.com/polypheny/Polypheny-DB/commit/f9b5d86723a0bd62e96b0c33f255b6f4f8bb642a) · [Joinregel und Regressionstest](https://github.com/polypheny/Polypheny-DB/commit/6f2851973a6b228f9628aac51f999ab21dcb7acf)

Im direkten Q19-Vergleich sank der kalte Median von **21,368 s auf 343,38 ms (62,23-fach)** und der warme Median von **21,081 s auf 90,98 ms (231,72-fach)**. Je Stand lief Q19 auf zwei frischen Servern jeweils einmal kalt und einmal warm, in AB/BA-Reihenfolge. Alle acht Ausführungen lieferten den erwarteten Umsatz. Die JAR-Prüfsumme des Endstands `final3.jar` lautet `f76371333b97a6d31a2b689afa076382c5116c7b2f66f842e452f754d86f1801`. [Rohmessungen](results/tpch-q19-samples.csv) · [Einzelwerte](results/tpch-q19-queries.csv) · [Messmanifest](results/tpch-q19-series.json)

## Paarvergleich vor der zusätzlichen Q19-Optimierung

Die folgenden Ergebnisse beschreiben den Vergleich des Builds nach der siebten Optimierungsrunde (SHA-256 `623aad44ab335bfa009050f4e345f07b3aa814394eb3dfbb8ad1f487dc881f5b`) mit dem Zwischenstand `final2.jar` (SHA-256 `560ca35d0eff0d01e6e374e7d09710d04f6be8a3000f6b1f9e7bf76f0615d618`). [Messmanifest](results/tpch-stage2-series.json)

Der Basisstand beantwortete im Profil `comparison` **14 von 22 Abfragen** korrekt. Auf dem Zwischenstand stimmten **alle 176 Ausführungen der 22 Abfragen** mit der Referenz überein. Für die 14 auf beiden Ständen geprüften Abfragen sank die Summe der kalten Mediane von **34,800 auf 19,621 Sekunden** (−43,62 %). Die Summe der warmen Mediane stieg von **15,797 auf 16,140 Sekunden** (+2,17 %). Q19 beanspruchte auf beiden Ständen über 97 % dieser warmen Zeit. Die Vergleichsgruppe und die getrennten Zeiten aller 22 Abfragen sind in der Einzel-Auswertung ersichtlich. [Einzelwerte und Fehler](results/tpch-stage2-queries.csv) · [Rohmessungen](results/tpch-stage2-samples.csv)

| Abfrage | Kalt vorher → nachher | Warm vorher → nachher | Beobachtung |
|---|---:|---:|---|
| Q2 | >45 s → 300 ms | — → 25 ms | Die Basis überschritt in beiden ersten Ausführungen die Frist. |
| Q5 | >45 s → 359 ms | — → 141 ms | Beide Basisläufe endeten vor der ersten Wiederholung. |
| Q7 | >45 s → 308 ms | — → 49 ms | Beide Basisläufe endeten vor der ersten Wiederholung. |
| Q8 | 14.446 → 253 ms | 58,31 → 35,11 ms | 57,17-fach kalt und 1,66-fach warm. |
| Q9 | 1.327 → 269 ms | 83,05 → 53,89 ms | 4,93-fach kalt und 1,54-fach warm. |
| Q19 | 16,212 → 16,450 s | 15,363 → 15,763 s | Höchste Laufzeit auf dem Zwischenstand. |
| Q20 | 506 → 451 ms | 30,74 → 35,48 ms | Der kalte Lauf war schneller, der warme 15,4 % langsamer. |
| Q21 | Heap erschöpft → 1.050 ms | Heap erschöpft → 382 ms | Alle acht Ausführungen auf dem Zwischenstand lieferten das erwartete Ergebnis. |

Q13, Q15 und Q18 scheiterten auf der Basis in allen Wiederholungen am generierten SQL. Q17 lieferte für ein leeres Aggregat die Zahl Null. Der Zwischenstand lieferte für jede dieser Abfragen die erwarteten Werte einschließlich SQL-NULL bei Q17. Insgesamt enthält die Rohdatei 112 gültige Basismessungen, 40 Fehler und sechs Zeitüberschreitungen bei der ersten Abfrageausführung. Diese Abbrüche verhinderten jeweils die drei warmen Wiederholungen. Die zwei Serverpaare erfassen die Streuung innerhalb dieses Entwicklungsaufbaus nur begrenzt. [Messparameter und JAR-Prüfsummen](results/tpch-stage2-series.json) · [Daten- und SQL-Prüfsummen](results/tpch-fixture.json)

## Daten und Referenzergebnisse erzeugen

Die folgenden Befehle laufen vom Repository-Stamm aus. Sie benötigen Python ab 3.9, einen C-Compiler, Make, JDK 17 und Docker. Das gepinnte Archiv enthält das TPC-H-Kit unter `tpch_tools_3.0.1/dbgen`. Das darin gebaute DBGEN meldet die Programmversion 3.0.0. Q1–Q5 und Q7–Q22 verwenden die Originalvorlagen in `queries/`. Für Q6 liegt die Vorlage im Hauptverzeichnis von DBGEN. [TPC-Spezifikationen](https://www.tpc.org/tpc_documents_current_versions/current_specifications5.asp) · [Quellstand des Kits](https://github.com/duckdb/duckdb-tpch/tree/d197042228b38f38ccb8f1a3a793fa1e83f1463a/tpch_tools_3.0.1/dbgen)

```sh
work=$(mktemp -d)
rev=d197042228b38f38ccb8f1a3a793fa1e83f1463a
curl --fail --location "https://codeload.github.com/duckdb/duckdb-tpch/tar.gz/$rev" -o "$work/kit.tgz"
echo "ea326372d14b7cef31c81600fbf08420d9f33f0d54dba1f29c98096061436f5b  $work/kit.tgz" | shasum -a 256 -c -
tar -xzf "$work/kit.tgz" -C "$work"
kit="$work/duckdb-tpch-$rev/tpch_tools_3.0.1/dbgen"
make -C "$kit" -j2

python3 -m venv "$work/venv"
"$work/venv/bin/python" -m pip install duckdb==1.3.2
"$work/venv/bin/python" tools/performance/tpc/tpch_prepare.py "$kit" "$work/sf001" --scale 0.01
```

Der Generator ruft `dbgen -s 0.01` und für jede Abfrage `qgen -d -s 0.01 N` auf. Die Fixtures enthalten 86.805 Zeilen. Davon entfallen 5 auf REGION, 25 auf NATION, 100 auf SUPPLIER, 1.500 auf CUSTOMER, 2.000 auf PART, 8.000 auf PARTSUPP, 15.000 auf ORDERS und 60.175 auf LINEITEM. Das Schema übernimmt die Tabellendefinitionen aus `dss.ddl` und die TPC-H-Primärschlüssel. Wie im Polypheny-Profil von OLTPBench werden Zeichenketten mit `VARCHAR` gespeichert. [Fixture-Erzeugung](tpch_prepare.py)

QGENs Ausgabelimit wird als `FETCH FIRST` ausgedrückt. Q1 verwendet für das Intervall von 90 Tagen die Standardschreibweise ohne explizite Tagespräzision. In Q15 gehören Anlegen und Löschen der View zur Abfrage. Für diese ursprünglichen Abfragen erzeugt DuckDB 575 Ergebniszeilen mit insgesamt 2.135 Zellen. `fixture.json` enthält die SHA-256-Werte der Eingaben, SQL-Texte und Referenzausgaben. Das Manifest des untersuchten Datensatzes hat SHA-256 `0dc07fe7f4df1e4058821a8f604393026454e8a4a1e1753910a37e8c099b5e4a`. [Referenzimplementierung der Abfragegeneratoren](https://github.com/duckdb/duckdb-tpch/tree/d197042228b38f38ccb8f1a3a793fa1e83f1463a/tpch_tools_3.0.1/dbgen)

## Vergleich zweier Polypheny-Builds

Die beiden Worktrees bauen die veröffentlichte Basis und den Endstand. Für den direkten Q19-Vergleich wird `before_revision` auf `f9b5d86723a0bd62e96b0c33f255b6f4f8bb642a` gesetzt. Beim Aufruf von `tpch_compare.py` werden dann `--cases 19 --pairs 2 --samples 2` verwendet. Der Client benötigt den Polypheny-JDBC-Treiber 3.1. Das lokale Messimage verwendete Linux/arm64 mit Temurin 17.0.21+9. Der Befehl nutzt dessen öffentliches Temurin-Basisimage mit demselben JDK.

```sh
before_revision=427f3d898fa86c52c84420a97825afcbe2a55a1b
after_revision=6f2851973a6b228f9628aac51f999ab21dcb7acf
git worktree add --detach "$work/before" "$before_revision"
git worktree add --detach "$work/after" "$after_revision"
(cd "$work/before" && ./gradlew -PwithoutpullingUi=true :dbms:shadowJar)
(cd "$work/after" && ./gradlew -PwithoutpullingUi=true :dbms:shadowJar)
BEFORE_JAR="$work/before/dbms/build/libs/dbms-0.10.1-SNAPSHOT.jar"
AFTER_JAR="$work/after/dbms/build/libs/dbms-0.10.1-SNAPSHOT.jar"

curl --fail --location https://repo.maven.apache.org/maven2/org/polypheny/polypheny-jdbc-driver/3.1/polypheny-jdbc-driver-3.1.jar -o "$work/jdbc.jar"
echo "c95f3dcac7e2a22c48d5ff4ab2d8fc5401e18f983df96a182f751302cc791bec  $work/jdbc.jar" | shasum -a 256 -c -
mkdir "$work/classes"
"$JAVA_HOME/bin/javac" -d "$work/classes" tools/performance/tpc/TpchJdbc.java
image=eclipse-temurin@sha256:bdd7eeee8f2259194d39a9525f09abfddcb97a7bdc6fcd97de6f83652e80f772
docker pull "$image"

python3 tools/performance/tpc/tpch_compare.py "$BEFORE_JAR" "$AFTER_JAR" \
    "$work/jdbc.jar" "$work/classes" "$work/sf001" "$work/paired" \
    --image "$image" --pairs 2 --warmups 0 --samples 4 --budget 45 --profile comparison
```

Jede Kombination aus Abfrage, Paar und Build erhält einen frischen Server mit 2 GiB maximalem Heap und eigenem HSQLDB-Store. Der Client lädt die Tabellen über parametrisierte Inserts in 256er-Batches und prüft jede Tabellenkardinalität. Erst danach misst er die erste, kalte Ausführung und drei Wiederholungen derselben SQL auf derselben Verbindung. „Kalt“ bezieht sich auf diese Abfrage. JVM und Store haben zuvor die Tabellen geladen. Die beiden Builds starten je Paar in umgekehrter Reihenfolge. Alle Messprozesse laufen nacheinander. [Paarvergleich](tpch_compare.py) · [Serverstart](tpch_container.sh)

Das Zeitfenster reicht vom Anlegen des JDBC-Statements bis zum Lesen und Schließen der Resultsets und zum Commit. Die Prüfung der bereits gelesenen Werte folgt außerhalb des Zeitfensters. Eine Frist von 45 Sekunden gilt für jede einzelne Ausführung. Beim Ablauf beendet der Runner den Client und der Container beendet den Server einschließlich der laufenden Planung. Unvollständige Serien und fehlgeschlagene Prüfungen sind in `samples.csv` gekennzeichnet. Für einen Zeitvergleich zählen nur erfolgreich geprüfte Ausführungen derselben Abfrage, Temperatur und SQL-Fassung auf beiden Seiten. `series.json` hält die Prüfsummen beider Distributionen, des Treibers, der Clientklassen und der Fixtures fest. [JDBC-Client](TpchJdbc.java)

Für die Auswertung berechnet der folgende Aufruf je Abfrage und Stand den Median der kalten Servermessungen. Für die warmen Messungen nimmt er zuerst pro Server den Median der drei Wiederholungen und anschließend den Median der Servermediane. Eine leere Zeitspalte kennzeichnet fehlende gültige Ausführungen. Der Faktor ist die Zeit vorher geteilt durch die Zeit nachher.

```sh
python3 tools/performance/tpc/tpch_collect.py "$work/paired" "$work/query-summary.csv"
```

## SQL-Profile und Ergebnisprüfung

| Profil | An Polypheny gesendete Fassung |
|---|---|
| `original` | Alle QGEN-Abfragen mit den oben beschriebenen Schreibweisen für Zeilenlimit und Intervall. |
| `comparison` | Q1 erweitert die Eingabeskala der drei AVG-Ausdrücke per `CAST(... AS DECIMAL(20,8))`. Q11 quotiert den Bezeichner `"value"`. Q2–Q10 und Q12–Q22 verwenden die ursprünglichen Fassungen. |
| `aliases` | Zusätzlich benennt Q13 die innere COUNT-Spalte, Q15 benennt die beiden Spalten in der View-Abfrage und Q18 benennt die SUM-Spalte. Dieses Profil dient der Diagnose von Spaltenauflösungsfehlern im JDBC-Adapter. |

Alle Profile prüfen dieselben erwarteten Zeilen der ursprünglichen DuckDB-Ausführung. Der JDBC-Client vergleicht Anzahl, Reihenfolge und jede Zelle. Für Zeichenketten, Datumswerte, NULL, Anzahlen und ganzzahlige Ergebnisse gilt exakte Übereinstimmung. Für die Durchschnitts- und Verhältniswerte aus Q1, Q8, Q14 und Q17 prüft er gemäß §2.1.3.5 die auf zwei Nachkommastellen gerundeten Ergebnisse mit höchstens 1 % Abweichung vom gerundeten Referenzwert. Für die übrigen gebrochenen Zahlen erlaubt der Client höchstens einen halben Cent, bei Referenzwerten mit bis zu zwei Nachkommastellen verlangt er exakte Gleichheit. Q17 erwartet bei diesen Eingabedaten SQL-NULL. Eine numerische Null führt zu einer fehlgeschlagenen Prüfung. [TPC-H-Präzisionsregeln, S. 24](https://www.tpc.org/tpc_documents_current_versions/pdf/tpc-h_v3.0.1.pdf#page=24)

Für einzelne Diagnosefälle lässt sich dasselbe Verfahren mit nur einem Build starten. Der Rückgabestatus zeigt an, ob alle angeforderten Abfragen erfolgreich geprüft wurden.

```sh
python3 tools/performance/tpc/tpch_cases.py "$BEFORE_JAR" \
    "$work/jdbc.jar" "$work/classes" "$work/sf001" "$work/diagnose" \
    --image "$image" --cases 1,11,13,15,18 --profile aliases --samples 1 --budget 45
```

Im ersten Lauf auf dem Basisstand lieferten 12 der 22 ursprünglichen Abfragen ein gültiges Ergebnis. Bei Q1 meldete HSQLDB für den mittleren Rabatt 0,04 gegenüber einem Referenzwert von 0,0477586. Q11 scheiterte am Alias `value`. Der Diagnoseversuch mit expliziter Präzision bzw. benannten Spalten bestätigte die Referenzergebnisse von Q1, Q11, Q13, Q15 und Q18. In einem weiteren Versuch erreichten Q2, Q5 und Q7 auch mit den ersten Änderungen an Datentypen und Regelwarteschlange die Frist von 45 Sekunden. [Diagnoseläufe](results/tpch-pilots.csv)
