import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyInteger;

public class SerializationWorkload {

    public static LongSupplier documents() {
        List<PolyDocument> documents = new ArrayList<>();
        for ( int row = 0; row < 8; row++ ) {
            Map<PolyString, PolyValue> fields = new LinkedHashMap<>();
            for ( int field = 0; field < 8; field++ ) {
                fields.put( PolyString.of( "field" + field ), field % 2 == 0
                        ? PolyString.of( "value-" + row + "-" + field )
                        : PolyInteger.of( row * 100 + field ) );
            }
            documents.add( PolyDocument.ofDocument( fields ) );
        }
        return () -> {
            long checksum = 0;
            for ( PolyDocument document : documents ) {
                checksum = 31 * checksum + document.serialize().hashCode();
            }
            return checksum;
        };
    }

}
