# TPC-C-Transaktionen über Polypheny-JDBC

Der Test führt alle fünf TPC-C-Transaktionstypen mit dem Loader und den Prozeduren des Polypheny-Forks von OLTPBench aus. Ein Terminal arbeitet über Prism/JDBC 3.1 mit einem HSQLDB-Store in einer frischen Polypheny-Instanz. Die Last bildet einen einzelnen aktiven Client ohne Denk- oder Eingabezeit ab. Der Vergleich untersucht Durchsatz und Antwortzeiten dieses Entwicklungsprofils. Eine zertifizierte TPC-C-Leistungskennzahl würde unter anderem mehrere Terminals, die vorgegebenen Wartezeiten und eine Auditierung erfordern. [Polypheny-OLTPBench](https://github.com/polypheny/OLTPBench/tree/14decff7b24779376d49e0bddee60ee2100e1651) · [TPC-C](https://www.tpc.org/tpcc/)

## Finaler Vorher-Nachher-Vergleich

Die Basis `427f3d898fa86c52c84420a97825afcbe2a55a1b` und der finale Stand `6f2851973a6b228f9628aac51f999ab21dcb7acf` liefen in vier frisch gestarteten Serverpaaren. Der finale Stand erkennt zusätzlich eine gemeinsame Spaltengleichheit in allen Zweigen eines `OR`-Filters als Join-Schlüssel. Jede der drei Messreihen vergleicht ihr gesamtes Änderungspaket mit frisch gemessenen Basisprozessen. [JAR-Prüfsummen und Fensterzustände](results/tpcc-series.json)

Der Median betrug **123,88 → 133,59 Commits/s (+7,84 %)**. Der finale Stand erzielte in allen vier Paaren einen höheren Durchsatz. Die Änderungen pro Paar waren +14,51 %, +6,44 %, +1,59 % und +6,52 %. Je Stand gingen 4.000 Transaktionsversuche in die Auswertung ein. [Alle 560 Mess- und Aufwärmzeilen](results/tpcc-samples.csv)

| Kennzahl | Basis | Finaler Stand | Änderung |
|---|---:|---:|---:|
| Commits/s | 123,88 | 133,59 | +7,84 % |
| Erfolgreiche NewOrders/min | 3.328,42 | 3.589,31 | +7,84 % |
| NewOrder, ms/Versuch | 11,3115 | 10,0304 | −11,33 % |
| Payment, ms/Versuch | 3,2519 | 3,1401 | −3,44 % |
| OrderStatus, ms/Versuch | 1,9114 | 1,7981 | −5,93 % |
| Delivery, ms/Versuch | 26,8094 | 27,5924 | +2,92 % |
| StockLevel, ms/Versuch | 10,2344 | 10,4918 | +2,51 % |

Das p95 der NewOrder-Fenster lag bei 15,18 → 14,29 ms, das der Payment-Fenster bei 3,85 → 3,96 ms. Je Prozess geht der Median der zehn Fenster-p95 in den Median der vier Prozesswerte ein. [Fensterlatenzen](results/tpcc-samples.csv)

Jeder Server schrieb 996 von 1.000 gewerteten Versuchen fest, darunter 446 NewOrders. Die vier erwarteten NewOrder-Rollbacks traten in denselben Fenstern auf. Nach Aufwärmen und Messung waren auf allen acht Servern 30.621 Aufträge, 30.602 Historienzeilen, 9.061 offene Aufträge und 306.045 Auftragspositionen vorhanden. Auch die kontrollierten Beträge, Sequenzen und beiden Leseprüfsummen stimmten nach jedem Fenster mit den zwei früheren Vergleichsreihen überein. [Geprüfte Zustände](results/tpcc-series.json)

## Zweite Vergleichsreihe mit Wiederverwendung des SQL-Syntaxbaums

Der Produktstand `f9b5d86723a0bd62e96b0c33f255b6f4f8bb642a` umfasste auch die Wiederverwendung vorbereiteter SQL-Syntaxbäume. Der Durchsatz stieg in allen vier Serverpaaren. Der Median betrug **132,53 → 142,63 Commits/s (+7,63 %)**. Die Änderungen pro Paar waren +8,42 %, +6,32 %, +8,11 % und +7,93 %. Die vier Paare umfassen 4.000 gewertete Transaktionsversuche je Stand. [Alle 560 Mess- und Aufwärmzeilen](results/tpcc-stage2-samples.csv) · [Prüfsummen und Fensterzustände](results/tpcc-stage2-series.json)

| Kennzahl | Basis | Zweiter Zwischenstand | Änderung |
|---|---:|---:|---:|
| Commits/s | 132,53 | 142,63 | +7,63 % |
| Erfolgreiche NewOrders/min | 3.560,68 | 3.832,23 | +7,63 % |
| NewOrder, ms/Versuch | 10,4739 | 9,4218 | −10,05 % |
| Payment, ms/Versuch | 3,0230 | 2,9241 | −3,27 % |
| OrderStatus, ms/Versuch | 1,7703 | 1,6652 | −5,94 % |
| Delivery, ms/Versuch | 25,1624 | 25,5978 | +1,73 % |
| StockLevel, ms/Versuch | 10,4309 | 9,8574 | −5,50 % |

Das p95 der NewOrder-Fenster lag bei 14,21 → 12,61 ms, das der Payment-Fenster bei 3,59 → 3,38 ms. [Fensterlatenzen](results/tpcc-stage2-samples.csv)

## Erste Vergleichsreihe vor der Wiederverwendung des SQL-Syntaxbaums

Die Kandidaten-JAR dieser Reihe hatte die SHA-256 `22c3b369916b103bd354b385b7ce52ccd671432dec60b9954ed9f09a817c0759`. Der Gesamtdurchsatz lag im Median bei **128,78 → 127,55 Commits/s (−0,95 %)**. Die vier gepaarten Durchsatzänderungen betrugen −4,21 %, +0,14 %, −2,03 % und +10,10 %. Bei dieser Streuung lässt sich aus dem vollständigen Transaktionsmix kein stabiler Durchsatzgewinn ableiten. Die isolierte Ersparnis beim Aufbau des Planners ist weiter unten ausgewiesen. [560 Rohmesswerte](results/tpcc-stage1-samples.csv) · [Manifest und Fensterzustände](results/tpcc-stage1-series.json)

| Kennzahl | Basis | Zwischenstand | Änderung |
|---|---:|---:|---:|
| Commits/s | 128,777 | 127,551 | −0,95 % |
| Erfolgreiche NewOrders/min | 3.459,91 | 3.426,98 | −0,95 % |
| NewOrder, ms/Versuch | 10,8417 | 10,9652 | +1,14 % |
| Payment, ms/Versuch | 3,1128 | 3,0843 | −0,91 % |
| OrderStatus, ms/Versuch | 1,7502 | 1,7595 | +0,53 % |
| Delivery, ms/Versuch | 25,8874 | 26,3376 | +1,74 % |
| StockLevel, ms/Versuch | 10,3753 | 10,4600 | +0,82 % |

## Daten, Transaktionen und Ergebnisprüfung

Jeder Server lädt denselben vollständigen Bestand für ein Warehouse, zehn Distrikte, 100.000 Artikel, 100.000 Lagerpositionen, 30.000 Kunden, 30.000 Aufträge, 30.000 Zahlungshistorienzeilen, 9.000 offene Aufträge und 299.858 Auftragspositionen. Die Reihenfolge des Ladevorgangs ist fest, der Datengenerator erhält den Seed 16217. Alle elf expliziten Indizes aus dem Polypheny-DDL sind auf beiden Ständen aktiv, einschließlich der Indizes zur Namenssuche nach Kunden und zur Suche einer Bestellung eines Kunden. Das Laden und das Anlegen der Indizes erfolgen vor den Zeitmessungen. [Schema und Indizes](https://github.com/polypheny/OLTPBench/blob/14decff7b24779376d49e0bddee60ee2100e1651/src/com/oltpbenchmark/benchmarks/tpcc/ddls/tpcc-polypheny-ddl.sql)

Ein Fenster enthält 45 NewOrder-, 43 Payment-, vier OrderStatus-, vier Delivery- und vier StockLevel-Versuche. Die getrennten Seeds 71003 und 11317 bestimmen Reihenfolge und Transaktionseingaben. Ein fachlich erwarteter Abbruch durch einen ungültigen Artikel zählt als NewOrder-Versuch, löst ein Rollback aus und zählt beim Durchsatz als null Commits. Jede andere Ausnahme beendet den Lauf. Die Zeit einer Transaktion umfasst JDBC-Kommunikation, Ergebnisverarbeitung und Commit bzw. Rollback. Die Fensterlaufzeit umfasst die Ausführung aller 100 Versuche. [JDBC-Client](TpccJdbc.java)

Der Runner setzt einen festen Ladezeitpunkt und pro Transaktion einen eindeutigen Zeitstempel. Der Primärschlüssel der Zahlungshistorie enthält zusätzlich das Datum, damit wiederholte Zahlungen desselben Kunden möglich sind. Die für andere SQL-Dialekte vorgesehenen `FOR UPDATE`-Klauseln entfallen in diesem Einzelterminalprofil. Nach dem erwarteten NewOrder-Rollback verwirft der Client die zugehörigen vorbereiteten Statements, da der Treiber 3.1 noch ausstehende Parameterbatches behält. Die fachlichen SQL-Schritte der fünf Transaktionstypen kommen aus den gepinnten Prozeduren. [Anpassungen am Loader und an den Prozeduren](tpcc-prepare.py) · [Transaktionsquellcode](https://github.com/polypheny/OLTPBench/tree/14decff7b24779376d49e0bddee60ee2100e1651/src/com/oltpbenchmark/benchmarks/tpcc/procedures)

Nach dem Laden prüft der Client die Tabellenkardinalitäten. Nach jedem Fenster prüft er Aufträge und Historienzeilen gegen die erfolgreichen NewOrder- und Payment-Commits, die Summe der nächsten Distrikt-Auftragsnummern und den Bestand offener Aufträge gegen die ausgelieferten Einträge. Zusätzlich muss die Zahl der Auftragspositionen der Summe aller im Auftragskopf gespeicherten Positionszahlen entsprechen. Vorher und nachher müssen für jedes Fenster auch Zahlungssumme, Kundenkontostand, die aggregierten OrderStatus-Details und das StockLevel-Ergebnis übereinstimmen. Diese Kontrollen erfolgen außerhalb der Transaktionsfenster. [Zustandsprüfung](TpccJdbc.java) · [Vergleich der Prozessläufe](tpcc-collect.py)

## Vorbereitung

Vorausgesetzt sind JDK 17, Python ab 3.8, Git, Docker, curl, unzip und shasum. Die folgenden Befehle laufen vom Stamm des Checkouts mit dieser Anleitung. Zwei eigene Git-Worktrees liefern den Basisstand nach Runde sieben und den finalen Produktivcode. Der Runner verwendet die daraus gebauten Server-JARs. Die Benchmarkbibliotheken stammen aus der veröffentlichten Distribution 1.2.1, der Generator und die fünf Prozeduren aus dem unten gepinnten neueren Quellstand. Die Distribution liefert unter anderem die generische OLTPBench-API. Ihre JDBC-Version wird beim Start durch den vorangestellten Treiber 3.1 ersetzt. [OLTPBench-Release 1.2.1](https://github.com/polypheny/OLTPBench/releases/tag/v1.2.1)

```sh
work=$(mktemp -d)
before_revision=427f3d898fa86c52c84420a97825afcbe2a55a1b
after_revision=6f2851973a6b228f9628aac51f999ab21dcb7acf
git worktree add --detach "$work/before" "$before_revision"
git worktree add --detach "$work/after" "$after_revision"
(cd "$work/before" && ./gradlew -PwithoutpullingUi=true :dbms:shadowJar)
(cd "$work/after" && ./gradlew -PwithoutpullingUi=true :dbms:shadowJar)
BEFORE_JAR="$work/before/dbms/build/libs/dbms-0.10.1-SNAPSHOT.jar"
AFTER_JAR="$work/after/dbms/build/libs/dbms-0.10.1-SNAPSHOT.jar"
test -s "$BEFORE_JAR" && test -s "$AFTER_JAR"

rev=14decff7b24779376d49e0bddee60ee2100e1651
git clone https://github.com/polypheny/OLTPBench.git "$work/oltp"
git -C "$work/oltp" checkout --detach "$rev"

archive=oltpbench-polypheny-1.2.1-jdk11-linux64
curl --fail --location "https://github.com/polypheny/OLTPBench/releases/download/v1.2.1/$archive.zip" -o "$work/oltp.zip"
echo "5480743fa32f531069e97f8d4697497c1243f864e8ba31247ffcf807a5014c38  $work/oltp.zip" | shasum -a 256 -c -
unzip -q "$work/oltp.zip" "$archive/lib/*.jar" -x "$archive/lib/jrt-fs.jar" -d "$work"
lib="$work/$archive/lib"
curl --fail --location https://repo.maven.apache.org/maven2/org/polypheny/polypheny-jdbc-driver/3.1/polypheny-jdbc-driver-3.1.jar -o "$work/jdbc.jar"
echo "c95f3dcac7e2a22c48d5ff4ab2d8fc5401e18f983df96a182f751302cc791bec  $work/jdbc.jar" | shasum -a 256 -c -
python3 tools/performance/tpc/tpcc-prepare.py "$work/oltp" "$lib" "$work/client" --javac "$JAVA_HOME/bin/javac"
```

## Gepaarte Messung

Jeder Lauf startet einen frischen Server mit maximal 2 GiB Heap und einen separaten Client mit maximal 768 MiB Heap im selben Container bei deaktiviertem externem Netzwerk. Die Hauptreihe umfasst vier Serverpaare in der Reihenfolge AB, BA, AB, BA. Jeder Server verarbeitet nach dem Laden vier Aufwärmfenster und zehn gewertete Fenster. Die Prozesse laufen seriell. Das verwendete Linux/arm64-Image enthält Temurin 17.0.21+9. Die folgenden Befehle können dessen öffentliches Java-Basisimage verwenden. [Serverstart](tpcc-container.sh) · [Reihenfolge und Prüfmanifest](tpcc-compare.py)

```sh
image=eclipse-temurin@sha256:bdd7eeee8f2259194d39a9525f09abfddcb97a7bdc6fcd97de6f83652e80f772
docker pull "$image"
python3 tools/performance/tpc/tpcc-compare.py "$BEFORE_JAR" "$AFTER_JAR" \
    "$work/jdbc.jar" "$lib" "$work/client/classes" "$work/paired" \
    --image "$image" --pairs 4 --warmups 4 --samples 10
```

`paired/samples.csv` enthält pro Prozess, Fenster und Transaktionstyp Versuchszahl, Commits, erwartete Abbrüche, Fensterzeit, Summe der Einzellatenzen sowie p50/p95 in Nanosekunden. Fenster mit Nummer ≤ 0 dienen dem Aufwärmen. Der Durchsatz eines Prozesses ist die Summe aller Commits geteilt durch die Summe der gewerteten Fensterzeiten. Die mittlere Transaktionslatenz verwendet alle Versuche des jeweiligen Typs. Das Vergleichsskript berichtet den Median dieser Prozesskennzahlen je Stand. `paired/series.json` enthält Ausführungsreihenfolge, SHA-256 der Server, des JDBC-Treibers sowie der Clientklassen und -bibliotheken, das verwendete Image und die geprüften Fensterzustände. Die Unterverzeichnisse enthalten die vollständigen Client- und Serverausgaben. [Auswertung](tpcc-collect.py)

Für einen kurzen Installationstest akzeptiert `tpcc-run.py` zusätzlich `--smoke --items 1000 --districts 1 --customers 100 --warmups 0 --samples 1`. In diesem Modus wird jede Prozedur einmal ausgeführt.

## Pilot zur Wiederverwendung des SQL-Syntaxbaums

Für die im JDBC-Profil beobachteten Abfragen prüfte derselbe SQL-Prozessor aus dem Kandidaten-JAR die Originaltexte der vorbereiteten OLTPBench-Statements. Zwölf von 17 verschiedenen SELECTs erlaubten die Wiederverwendung. Im gemessenen Transaktionsmix waren das 9.589 von 10.526 Abfrageausführungen (91,1 %) und 80,9 % der Zeit in `executeQuery`. Alle 7.259 ITEM- und STOCK-Einzellookups gehörten dazu. Die fünf übrigen Texte enthalten unter anderem MIN, SUM, COUNT DISTINCT oder eine explizite Sortierung. [Abdeckung je Statement](results/tpcc-syntax-coverage.csv)

Der einzelne Kandidatenprozess nach dieser Änderung erreichte 138,31 Commits/s und 9,713 ms je NewOrder-Versuch. Die vier Basisprozesse der ersten kontrollierten Reihe lagen bei einem Median von 128,78 Commits/s bzw. 10,842 ms. Der erste dieser Prozesse ist in der Pilot-CSV als historische Referenz markiert. Alle 14 Fensterzustände stimmten überein. [Pilotfenster und ursprünglicher Basisprozess](results/tpcc-prepared-pilot.csv)

## Zwischenmessung und Profil

Eine erste Vergleichsstufe mit einem Paar, zwei Aufwärm- und fünf Messfenstern ergab 116,99 → 91,27 Commits/s. Währenddessen liefen TPC-H-Piloten auf demselben Host. Das Zwischenresultat veranlasste die getrennte Profilierung und den seriellen Hauptlauf. Die absoluten Werte der Zwischen- und Hauptreihe haben wegen Lastsituation und Aufwärmdauer unterschiedliche Vergleichsbedingungen. [Einzelfenster der Zwischenmessung](results/tpcc-interim.csv)

Zwei eigene Basisläufe zeichneten nach dem Laden und zwei Aufwärmfenstern acht weitere Fenster mit 800 Versuchen auf. Je Profil entfielen 10.526 JDBC-Aufrufe auf `executeQuery`, 3.736 auf `executeUpdate`, 710 auf `executeBatch`, 795 auf Commits, fünf auf erwartete Rollbacks und 50 auf `prepareStatement`. Die ITEM- und STOCK-Einzellookups des NewOrder-Pfads machten zusammen 7.259 der 10.526 Abfragen aus. Die gemessenen JDBC-Methoden belegten in den zwei Läufen 89,7 % und 90,9 % der Client-Fensterzeit, einschließlich Transport und Wartezeit. Prüfabfragen außerhalb der Zeitfenster sind in diesen Zählern ausgeschlossen. [JDBC-Zeiten und Aufrufe je SQL](results/tpcc-jdbc-profile.csv)

Das Server-Profil mit Java Flight Recorder und einem CPU-Abtastintervall von 2 ms enthielt 915 Ausführungssamples. 898 davon entfielen auf den Prism-Verbindungsthread. 246 Stacks durchliefen HSQLDB, 41 den Konstruktor von `VolcanoQueryProcessor`. In 22 Stacks war `VolcanoPlanner.addRule` die innerste Polypheny-Methode. Diese Gruppen können sich überlappen. Das Profil schließt auch die Zustandsprüfungen zwischen den gemessenen Fenstern ein. [JFR-Stichproben nach Methode, Subsystem und Thread](results/tpcc-jfr-cpu.csv)

Der Planner vermeidet jetzt beim Anlegen der Standardregeln die Suche nach konkreten Operanden, solange ausschließlich die beiden Startklassen bekannt sind. Für die Eindeutigkeitsprüfung von Regelnamen speichert er pro Name dessen Besitzerklasse. Drei isolierte JVM-Paare verglichen den ursprünglichen Server mit derselben Distribution und den beiden geänderten Plannerklassen. Jede JVM konstruierte in sechs Aufwärm- und sieben Messfenstern je 1.024 vollständige Query-Processor-Instanzen. Jede Instanz registrierte 125 Regeln. Die Mediane über die pro Prozess gebildeten Fenstermediane waren 13,455 → 9,740 µs (−27,6 %) und 51.224 → 34.744 Bytes (−32,2 %) je Instanz. Der Speicherwert stammt aus dem Thread-Allokationszähler der JVM. [Isolierte Messwerte](results/tpcc-planner.csv) · [Kontrollprogramm](TpccPlannerProbe.java)

Für die isolierte Wiederholung werden die beiden geänderten Plannerklassen gegen die Basis-JAR kompiliert. Lombok 1.18.36 erzeugt die Zugriffsmethoden von `VolcanoPlanner`. Der Kontrolllauf verwendet Temurin 17.0.16+8 auf macOS/arm64. Die Variablen `work` und `BEFORE_JAR` stammen aus der Vorbereitung.

```sh
PLANNER_CLASSES="$work/planner-classes"
planner_sources="$work/after/core/src/main/java/org/polypheny/db/plan"
mkdir "$PLANNER_CLASSES" "$work/probe"
lombok="$work/lombok-1.18.36.jar"
curl --fail --location https://repo.maven.apache.org/maven2/org/projectlombok/lombok/1.18.36/lombok-1.18.36.jar -o "$lombok"
echo "73b6b05b6a2d365b700bab08d30f94de9d336490bc0acce5b6181fef48cbf18e  $lombok" | shasum -a 256 -c -
"$JAVA_HOME/bin/javac" -proc:none -cp "$BEFORE_JAR" -d "$PLANNER_CLASSES" "$planner_sources/AbstractAlgPlanner.java"
"$JAVA_HOME/bin/javac" -cp "$PLANNER_CLASSES:$BEFORE_JAR:$lombok" -processorpath "$lombok" \
    -d "$PLANNER_CLASSES" "$planner_sources/volcano/VolcanoPlanner.java"
"$JAVA_HOME/bin/javac" -proc:none -cp "$BEFORE_JAR" -d "$work/probe" tools/performance/tpc/TpccPlannerProbe.java

run_probe() {
    probe_cp="$work/probe:$BEFORE_JAR"
    if [ "$2" = after ]; then probe_cp="$PLANNER_CLASSES:$probe_cp"; fi
    POLYPHENY_HOME="$work/probe-home" "$JAVA_HOME/bin/java" -Xms256m -Xmx256m -XX:ActiveProcessorCount=2 \
        -cp "$probe_cp" TpccPlannerProbe > "$work/probe/$1-$2.csv"
}
run_probe 1 before
run_probe 1 after
run_probe 2 after
run_probe 2 before
run_probe 3 before
run_probe 3 after
```

Jede Ausgabedatei enthält in dieser Reihenfolge Fensternummer, Konstruktionen, Nanosekunden und Bytes je Konstruktion sowie die Regelanzahl. Die Fenster −6 bis −1 wärmen die JVM auf, die Fenster 0 bis 6 gehen in die Auswertung ein.
