import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.zip.CRC32;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.catalogs.AllocationCatalog;
import org.polypheny.db.catalog.entity.allocation.AllocationPartition;
import org.polypheny.db.catalog.entity.allocation.AllocationPartitionGroup;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.catalog.impl.allocation.PolyAllocRelCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.DataPlacementRole;
import org.polypheny.db.catalog.logistic.PartitionType;
import org.polypheny.db.catalog.logistic.PlacementType;
import org.polypheny.db.catalog.snapshot.impl.AllocSnapshotImpl;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.sql.language.SqlLiteral;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.temporal.PolyCypherTemporal;

public class StorageThird {
    public static LongSupplier hexLiteral() {
        byte[][] payloads = new byte[32][1024];
        String[] literals = new String[payloads.length];
        CRC32 expected = new CRC32();
        for (int i = 0; i < payloads.length; i++) {
            for (int j = 0; j < payloads[i].length; j++) {
                payloads[i][j] = (byte) (i * 13 + j * 31);
            }
            payloads[i][0] = (byte) (i % 16);
            String hex = HexFormat.of().formatHex(payloads[i]);
            literals[i] = i % 2 == 0 ? hex : hex.substring(1).toUpperCase(Locale.ROOT);
            expected.update(payloads[i]);
        }
        long expectedCrc = expected.getValue();
        return () -> {
            CRC32 actual = new CRC32();
            for (int i = 0; i < literals.length; i++) {
                PolyBinary result = SqlLiteral.createBinaryString(literals[i], ParserPos.ZERO).value.asBinary();
                if (result.count != literals[i].length() || !Arrays.equals(result.value, payloads[i])) {
                    throw new AssertionError("Incorrect SQL binary value at literal " + i);
                }
                actual.update(result.value);
            }
            if (actual.getValue() != expectedCrc) {
                throw new AssertionError("Incorrect binary checksum");
            }
            return actual.getValue();
        };
    }

    public static LongSupplier partitionGroups() {
        return snapshot(512, 4);
    }

    public static LongSupplier smallPartitionGroups() {
        return snapshot(1, 1);
    }

    private static LongSupplier snapshot(int groupCount, int perGroup) {
        Catalog.memoryCatalog = true;
        Catalog.setAndGetInstance(new PolyCatalog());
        LogicalNamespace namespace = new LogicalNamespace(1L, "bench", DataModel.RELATIONAL, false, false);
        PolyAllocRelCatalog catalog = new PolyAllocRelCatalog(namespace);
        long expected = 0;
        for (int group = 0; group < groupCount; group++) {
            long tableId = group / 8 + 1;
            catalog.partitionGroups.put((long) group, new AllocationPartitionGroup(group, "g" + group, tableId, 1, 0, false));
            for (int j = 0; j < perGroup; j++) {
                long id = (long) j * groupCount + group;
                catalog.partitions.put(id, new AllocationPartition(id, 1, tableId, group, PlacementType.MANUAL, "p" + id,
                        DataPlacementRole.UP_TO_DATE, false, List.of(), PartitionType.HASH));
                expected += (group + 1) * id;
            }
        }
        long expectedSum = expected;
        Map<Long, AllocationCatalog> catalogs = Map.of(1L, catalog);
        return () -> {
            AllocSnapshotImpl snapshot = new AllocSnapshotImpl(catalogs, Map.of());
            long sum = 0;
            for (int group = 0; group < groupCount; group++) {
                List<AllocationPartition> members = snapshot.getPartitionsFromGroup(group);
                if (members.size() != perGroup) {
                    throw new AssertionError("Incorrect partition count in group " + group);
                }
                for (AllocationPartition member : members) {
                    if (member.id % groupCount != group) {
                        throw new AssertionError("Unexpected partition " + member.id + " in group " + group);
                    }
                    sum += (group + 1) * member.id;
                }
            }
            if (sum != expectedSum) {
                throw new AssertionError("Incomplete snapshot");
            }
            return sum;
        };
    }

    public static LongSupplier temporalText() {
        DateTimeFormatter formatter = new DateTimeFormatterBuilder().appendPattern("HH:mm:ss")
                .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).toFormatter(Locale.ROOT);
        PolyCypherTemporal[] times = new PolyCypherTemporal[2048];
        long expected = 0;
        for (int i = 0; i < times.length; i++) {
            int nanos = switch (i % 5) {
                case 0 -> 0;
                case 1 -> (i % 9 + 1) * 100_000_000;
                case 2 -> i * 1000;
                case 3 -> i;
                default -> 987_654_321;
            };
            LocalTime time = LocalTime.ofSecondOfDay(i * 37L % 86400).withNano(nanos);
            String text = nanos == 0 ? time.toString() : formatter.format(time);
            if (i % 2 == 0) {
                times[i] = PolyCypherTemporal.of(time);
            } else {
                times[i] = PolyCypherTemporal.of(time.atOffset(ZoneOffset.ofHoursMinutes(5, 30)));
                text += "+05:30";
            }
            expected += text.hashCode();
        }
        long expectedSum = expected;
        return () -> {
            long sum = 0;
            for (PolyCypherTemporal time : times) {
                sum += time.toString().hashCode();
            }
            if (sum != expectedSum) {
                throw new AssertionError("Unexpected Cypher time string");
            }
            return sum;
        };
    }
}
