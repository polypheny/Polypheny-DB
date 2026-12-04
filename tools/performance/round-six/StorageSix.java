import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.LongSupplier;
import org.polypheny.db.adapter.index.CowMultiHashIndex;
import org.polypheny.db.adapter.index.IndexManager;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.catalogs.LogicalDocumentCatalog;
import org.polypheny.db.catalog.catalogs.LogicalGraphCatalog;
import org.polypheny.db.catalog.entity.logical.LogicalCollection;
import org.polypheny.db.catalog.entity.logical.LogicalGraph;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.catalog.impl.logical.DocumentCatalog;
import org.polypheny.db.catalog.impl.logical.GraphCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.snapshot.impl.LogicalDocSnapshotImpl;
import org.polypheny.db.catalog.snapshot.impl.LogicalGraphSnapshotImpl;
import org.polypheny.db.transaction.PolyXid;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;

public class StorageSix {
    private static volatile LogicalDocSnapshotImpl builtSnapshot;

    private static Map<Long, LogicalDocumentCatalog> documentCatalogs(int size) {
        Catalog.memoryCatalog = true;
        Catalog.setAndGetInstance(new PolyCatalog());
        Map<Long, LogicalDocumentCatalog> catalogs = new HashMap<>();
        for (long namespace = 1; namespace <= 2; namespace++) {
            boolean sensitive = namespace == 1;
            DocumentCatalog catalog = new DocumentCatalog(new LogicalNamespace(namespace, "db" + namespace,
                    DataModel.DOCUMENT, sensitive, false));
            for (int i = 0; i < size; i++) {
                long id = namespace * size + i;
                String name = "Collection" + i;
                catalog.collections.put(id, new LogicalCollection(id, name, namespace, EntityType.ENTITY, true));
            }
            catalogs.put(namespace, catalog);
        }
        return catalogs;
    }

    public static LongSupplier buildCollections() {
        int size = 512;
        Map<Long, LogicalDocumentCatalog> catalogs = documentCatalogs(size);
        return () -> {
            LogicalDocSnapshotImpl snapshot = new LogicalDocSnapshotImpl(catalogs);
            builtSnapshot = snapshot;
            int total = snapshot.getCollections(1, null).size() + snapshot.getCollections(2, null).size();
            if (total != 2 * size) {
                throw new AssertionError("Wrong number of collections in snapshot");
            }
            return total;
        };
    }

    public static LongSupplier collectionNames() {
        int size = 512;
        String[] queries = new String[size];
        long[] expected = new long[size];
        LogicalDocSnapshotImpl snapshot = new LogicalDocSnapshotImpl(documentCatalogs(size));
        for (int i = 0; i < size; i++) {
            int namespace = 1 + i % 2;
            boolean missing = i % 4 < 2;
            String name = "Collection" + i;
            queries[i] = missing ? "absent" + i : namespace == 1 ? name : name.toUpperCase(Locale.ROOT);
            expected[i] = missing ? -1 : namespace * size + i;
        }
        return () -> {
            long hash = 1;
            for (int j = 0; j < size; j++) {
                int i = j * 43 % size;
                LogicalCollection match = snapshot.getCollection(1 + i % 2, queries[i]).orElse(null);
                long id = match == null ? -1 : match.id;
                if (id != expected[i]) {
                    throw new AssertionError("Wrong collection for " + queries[i]);
                }
                hash = hash * 31 + id;
            }
            return hash;
        };
    }

    public static LongSupplier graphList() {
        return graphList(512);
    }

    public static LongSupplier smallGraphList() {
        return graphList(4);
    }

    private static LongSupplier graphList(int size) {
        Catalog.memoryCatalog = true;
        Catalog.setAndGetInstance(new PolyCatalog());
        Map<Long, LogicalGraphCatalog> catalogs = new HashMap<>();
        for (long i = 0; i < size; i++) {
            catalogs.put(i, new GraphCatalog(new LogicalNamespace(i, "graph" + i, DataModel.GRAPH, false, false)));
        }
        LogicalGraphSnapshotImpl snapshot = new LogicalGraphSnapshotImpl(catalogs);
        List<LogicalGraph> expected = List.copyOf(snapshot.getGraphs(null));
        if (expected.size() != size || new HashSet<>(expected).size() != size
                || expected.stream().anyMatch(graph -> snapshot.getGraph(graph.id).orElseThrow() != graph)) {
            throw new AssertionError("Incomplete graph inventory");
        }
        return () -> {
            long hash = 1;
            for (int page = 0; page < 64; page++) {
                List<LogicalGraph> graphs = snapshot.getGraphs(null);
                if (graphs.size() != size) {
                    throw new AssertionError("Wrong graph count");
                }
                for (int i = 0; i < size; i++) {
                    LogicalGraph graph = graphs.get(i);
                    if (graph != expected.get(i)) {
                        throw new AssertionError("Wrong graph order");
                    }
                    hash = 31 * hash + graph.id;
                }
            }
            return hash;
        };
    }

    public static LongSupplier indexMembership() {
        int size = 2048;
        CowMultiHashIndex index = new CowMultiHashIndex(1, "bench", null, null, List.of("a", "b"), List.of("id"));
        PolyXid committed = new PolyXid(new byte[]{1}, new byte[]{1});
        PolyXid reader = new PolyXid(new byte[]{2}, new byte[]{2});
        for (int i = 0; i < size; i++) {
            PolyXid writer = i % 2 == 0 ? committed : reader;
            index.insert(writer, indexKey(i), List.of(PolyInteger.of(i)));
        }
        IndexManager.getInstance().commit(committed);
        index.barrier(reader);
        List<List<PolyValue>> present = new ArrayList<>();
        List<List<PolyValue>> missing = new ArrayList<>();
        for (int j = 0; j < size; j++) {
            int i = j * 43 % size;
            present.add(indexKey(i));
            missing.add(indexKey(i + size));
        }
        return () -> {
            int batchSize = 32;
            long checked = 0;
            for (int i = 0; i < size; i += batchSize) {
                if (!index.containsAll(reader, present.subList(i, i + batchSize))
                        || index.containsAny(reader, missing.subList(i, i + batchSize))) {
                    throw new AssertionError("Wrong bulk index visibility");
                }
                checked += 2L * batchSize;
            }
            return checked;
        };
    }

    private static List<PolyValue> indexKey(int i) {
        return List.of(PolyInteger.of(i / 16), PolyInteger.of(i % 16));
    }
}
