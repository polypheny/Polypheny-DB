import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.function.LongSupplier;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.allocation.AllocationColumn;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.logical.LogicalForeignKey;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.catalog.impl.logical.RelationalCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.ForeignKeyOption;
import org.polypheny.db.catalog.logistic.PlacementType;
import org.polypheny.db.catalog.snapshot.impl.LogicalRelSnapshotImpl;
import org.polypheny.db.monitoring.InMemoryRepository;
import org.polypheny.db.monitoring.events.metrics.QueryDataPointImpl;
import org.polypheny.db.routing.ColumnDistribution.FullPartition;
import org.polypheny.db.routing.ColumnDistribution.PartialPartition;

public class StorageFive {
    public static LongSupplier foreignKeys() {
        Catalog.memoryCatalog = true;
        Catalog.setAndGetInstance(new PolyCatalog());
        LogicalNamespace namespace = new LogicalNamespace(1L, "bench", DataModel.RELATIONAL, false, false);
        RelationalCatalog catalog = new RelationalCatalog(namespace);
        int tables = 256;
        for (long table = 1; table <= tables; table++) {
            catalog.tables.put(table, new LogicalTable(table, "t" + table, namespace.id, EntityType.ENTITY, null, true));
            for (int k = 0; k < 4; k++) {
                long id = table * 4 + k;
                catalog.keys.put(id, new LogicalForeignKey(id, "fk" + id, table, namespace.id, 0,
                        table % tables + 1, namespace.id, List.of(id), List.of(1L),
                        ForeignKeyOption.RESTRICT, ForeignKeyOption.RESTRICT));
            }
        }
        LogicalRelSnapshotImpl snapshot = new LogicalRelSnapshotImpl(Map.of(namespace.id, catalog));
        for (long table = 1; table <= tables; table++) {
            long id = table;
            List<LogicalForeignKey> reference = snapshot.getForeignKeys().stream().filter(key -> key.entityId == id).toList();
            if (!reference.equals(snapshot.getForeignKeys(id))) {
                throw new AssertionError("Wrong foreign key order");
            }
        }
        return () -> {
            long hash = 1;
            for (int i = 0; i < tables; i++) {
                long table = 1 + (i * 43) % tables;
                List<LogicalForeignKey> keys = snapshot.getForeignKeys(table);
                int found = 0;
                for (LogicalForeignKey key : keys) {
                    int offset = (int) (key.id - table * 4);
                    if (key.entityId != table || offset < 0 || offset > 3) {
                        throw new AssertionError("Unexpected foreign key");
                    }
                    found |= 1 << offset;
                    hash = hash * 31 + key.id;
                }
                if (found != 15 || keys.size() != 4) {
                    throw new AssertionError("Incomplete foreign keys");
                }
            }
            return hash;
        };
    }

    public static LongSupplier routeDistribution() {
        return routeDistribution(384);
    }

    public static LongSupplier smallRouteDistribution() {
        return routeDistribution(8);
    }

    private static LongSupplier routeDistribution(int distinct) {
        AllocationColumn[] expected = new AllocationColumn[distinct];
        List<PartialPartition> partials = new ArrayList<>();
        for (int p = 0; p < 4; p++) {
            long placement = p + 1;
            AllocationTable alloc = new AllocationTable(placement, placement, 1, 1, 1, placement);
            List<AllocationColumn> columns = new ArrayList<>();
            for (int c = 0; c < distinct; c++) {
                int id = (c * 47 + 13 * p) % distinct;
                if (id % 4 == p || id % 4 == (p + 1) % 4) {
                    AllocationColumn column = new AllocationColumn(1, placement, 1, id + 512L,
                            PlacementType.MANUAL, id, placement);
                    columns.add(column);
                    if (expected[id] == null) {
                        expected[id] = column;
                    }
                }
            }
            partials.add(new PartialPartition(alloc, columns));
        }
        FullPartition partition = new FullPartition(1, partials);
        return () -> {
            long hash = 1;
            for (int i = 0; i < 16; i++) {
                List<AllocationColumn> result = partition.getOrderedColumns();
                if (result.size() != expected.length) {
                    throw new AssertionError("Wrong number of routed columns");
                }
                for (int j = 0; j < expected.length; j++) {
                    if (result.get(j) != expected[j]) {
                        throw new AssertionError("Wrong allocation/order for column " + j);
                    }
                    hash = 31 * hash + result.get(j).columnId;
                }
            }
            return hash;
        };
    }

    public static LongSupplier monitoringWindow() {
        return monitoringWindow(64);
    }

    public static LongSupplier broadMonitoringWindow() {
        return monitoringWindow(3584);
    }

    private static LongSupplier monitoringWindow(int selected) {
        int count = 4096;
        InMemoryRepository repository = new InMemoryRepository();
        Random random = new Random(2048);
        QueryDataPointImpl[] chronological = new QueryDataPointImpl[count];
        for (int i = 0; i < count; i++) {
            chronological[i] = QueryDataPointImpl.builder().Id(new UUID(random.nextLong(), random.nextLong()))
                    .recordedTimestamp(new Timestamp(10_000L + i)).build();
        }
        List<QueryDataPointImpl> insertionOrder = new ArrayList<>(Arrays.asList(chronological));
        Collections.shuffle(insertionOrder, random);
        insertionOrder.forEach(repository::dataPoint);
        Timestamp lower = chronological[selected].timestamp();
        Timestamp upper = chronological[count - selected - 1].timestamp();
        return () -> {
            List<QueryDataPointImpl> before = repository.getDataPointsBefore(QueryDataPointImpl.class, lower);
            List<QueryDataPointImpl> after = repository.getDataPointsAfter(QueryDataPointImpl.class, upper);
            if (before.size() != selected || after.size() != selected) {
                throw new AssertionError("Wrong monitoring window size");
            }
            long hash = 1;
            for (int i = 0; i < selected; i++) {
                if (before.get(i) != chronological[selected - i - 1] || after.get(i) != chronological[count - i - 1]) {
                    throw new AssertionError("Wrong monitoring point or order");
                }
                hash = 31 * hash + before.get(i).id().getLeastSignificantBits() + after.get(i).id().getLeastSignificantBits();
            }
            return hash;
        };
    }
}
