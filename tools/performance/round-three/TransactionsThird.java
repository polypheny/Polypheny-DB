import java.util.Random;
import java.util.function.LongSupplier;
import org.polypheny.db.transaction.PUID;
import org.polypheny.db.transaction.PolyXid;

public class TransactionsThird {
    public static LongSupplier transactionIds() {
        Random random = new Random(46329);
        PUID node = new PUID(random.nextLong(), random.nextLong());
        PUID user = new PUID(random.nextLong(), random.nextLong());
        PUID connection = new PUID(random.nextLong(), random.nextLong());
        PUID[] ids = new PUID[4096];
        PolyXid[] active = new PolyXid[ids.length];
        long expected = 0;
        for (int i = 0; i < ids.length; i++) {
            ids[i] = new PUID(random.nextLong(), random.nextLong());
            expected += ids[i].getMostSignificantBits() ^ ids[i].getLeastSignificantBits();
        }
        long checksum = expected;
        return () -> {
            for (int i = 0; i < ids.length; i++) {
                active[i] = PolyXid.generateGlobalTransactionIdentifier(node, user, connection, ids[i]);
            }
            long sum = 0;
            for (PolyXid xid : active) {
                PUID id = xid.getTransactionId();
                sum += id.getMostSignificantBits() ^ id.getLeastSignificantBits();
            }
            if (sum != checksum) {
                throw new AssertionError("Unexpected transaction identifiers");
            }
            return sum;
        };
    }
}
