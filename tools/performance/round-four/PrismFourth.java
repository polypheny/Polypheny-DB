import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;
import java.util.zip.CRC32;
import org.polypheny.db.prisminterface.utils.PrismUtils;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.prism.Frame;
import org.polypheny.prism.ProtoBoolean;
import org.polypheny.prism.ProtoInteger;
import org.polypheny.prism.ProtoNull;
import org.polypheny.prism.ProtoValue;
import org.polypheny.prism.RelationalFrame;
import org.polypheny.prism.Row;

public class PrismFourth {
    public static LongSupplier flagFrame() {
        return flagFrame(4096, 8);
    }

    public static LongSupplier flagFrame(int rowCount, int flags) {
        List<List<PolyValue>> rows = new ArrayList<>();
        RelationalFrame.Builder reference = RelationalFrame.newBuilder();
        for (int id = 0; id < rowCount; id++) {
            List<PolyValue> values = new ArrayList<>();
            Row.Builder row = Row.newBuilder();
            values.add(PolyInteger.of(id));
            row.addValues(ProtoValue.newBuilder().setInteger(ProtoInteger.newBuilder().setInteger(id)));
            for (int column = 0; column < flags; column++) {
                int code = (id * 3 + column) % 8;
                if (code < 2) {
                    values.add(null);
                    row.addValues(ProtoValue.newBuilder().setNull(ProtoNull.getDefaultInstance()));
                } else {
                    values.add(PolyBoolean.of(code % 2 == 0));
                    row.addValues(ProtoValue.newBuilder().setBoolean(ProtoBoolean.newBuilder().setBoolean(code % 2 == 0)));
                }
            }
            rows.add(values);
            reference.addRows(row);
        }
        CRC32 oracle = new CRC32();
        oracle.update(Frame.newBuilder().setIsLast(true).setRelationalFrame(reference).build().toByteArray());
        long expected = oracle.getValue();
        return () -> {
            Frame frame = PrismUtils.buildRelationalFrame(true, rows, List.of(), false);
            CRC32 actual = new CRC32();
            actual.update(frame.toByteArray());
            if (actual.getValue() != expected || frame.getRelationalFrame().getRowsCount() != rows.size()) {
                throw new AssertionError("Unexpected Prism result frame");
            }
            return actual.getValue();
        };
    }
}
