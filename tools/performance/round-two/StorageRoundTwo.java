import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.function.LongSupplier;
import java.util.zip.CRC32;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.sql.language.SqlLiteral;
import org.polypheny.db.transaction.PolyXid;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.PolySerializable;
import org.polypheny.db.type.entity.temporal.PolyCypherTemporal;
import org.polypheny.db.util.FileInputHandle;

public class StorageRoundTwo {
    /** A disk-backed upload smaller than the configured in-memory cache. */
    public static LongSupplier upload() throws IOException {
        PolyXid xid = new PolyXid(new byte[0], new byte[0]);
        Transaction tx = (Transaction) Proxy.newProxyInstance(Transaction.class.getClassLoader(),
                new Class<?>[]{Transaction.class}, (proxy, method, args) -> xid);
        Statement stmt = (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class}, (proxy, method, args) -> method.getName().equals("getTransaction") ? tx : null);
        checkUploadBoundaries(stmt);
        byte[] source = new byte[64 * 1024];
        for (int i = 0; i < source.length; i++) {
            source[i] = (byte) (31 * i);
        }
        Path file = Files.createTempFile(Path.of("."), "upload-", ".bin");
        Files.write(file, source);
        CRC32 expected = new CRC32();
        expected.update(source);
        RuntimeConfig.FILE_HANDLE_CACHE_SIZE.setInteger(source.length + 1);
        return () -> {
            try {
                FileInputHandle handle = new FileInputHandle(stmt, Files.newInputStream(file));
                try (InputStream result = handle.getData()) {
                    CRC32 checksum = new CRC32();
                    checksum.update(result.readAllBytes());
                    if (checksum.getValue() != expected.getValue()) {
                        throw new AssertionError("Upload changed");
                    }
                    return checksum.getValue();
                } finally {
                    handle.close();
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        };
    }

    private static void checkUploadBoundaries(Statement stmt) throws IOException {
        for (int threshold : List.of(0, 8)) {
            RuntimeConfig.FILE_HANDLE_CACHE_SIZE.setInteger(threshold);
            for (int size : List.of(0, 7, 8, 9)) {
                byte[] source = new byte[size];
                Arrays.fill(source, (byte) 0xA7);
                InputStream partial = new ByteArrayInputStream(source) {
                    @Override
                    public int read(byte[] b, int off, int len) {
                        return super.read(b, off, Math.min(3, len));
                    }
                };
                FileInputHandle handle = new FileInputHandle(stmt, partial);
                try (InputStream result = handle.getData()) {
                    if (!Arrays.equals(source, result.readAllBytes())) {
                        throw new AssertionError("Incorrect upload at threshold " + threshold + " and length " + size);
                    }
                } finally {
                    handle.close();
                }
            }
        }
    }

    /** Read 32 previously encoded dates using their concrete ActiveJ type. */
    public static LongSupplier typedDecode() {
        String[] payloads = new String[32];
        long expected = 0;
        for (int i = 0; i < payloads.length; i++) {
            LocalDate date = LocalDate.of(2026, 1, 1).plusDays(i);
            payloads[i] = PolyCypherTemporal.of(date).serialize();
            expected += date.toEpochDay();
        }
        long expectedDays = expected;
        return () -> {
            long days = 0;
            for (String payload : payloads) {
                PolyCypherTemporal decoded = PolySerializable.deserialize(payload, PolyCypherTemporal.class);
                if (decoded.kind != PolyCypherTemporal.Kind.DATE) {
                    throw new AssertionError("Wrong decoded type");
                }
                days += decoded.days;
            }
            if (days != expectedDays) {
                throw new AssertionError("Wrong decoded dates");
            }
            return days;
        };
    }

    /** Parse 64 SQL binary literal bodies and derive their SQL types, including leading zeroes and odd widths. */
    public static LongSupplier binaryWidth() {
        String[] literals = new String[64];
        long expected = 0;
        for (int i = 0; i < literals.length; i++) {
            int digits = (i * 43) % 512;
            literals[i] = "00aB18CF".repeat((digits + 7) / 8).substring(0, digits);
            expected += (digits + 1) / 2;
        }
        long expectedBytes = expected;
        return () -> {
            long bytes = 0;
            for (String literal : literals) {
                bytes += SqlLiteral.createBinaryString(literal, ParserPos.ZERO).createSqlType(AlgDataTypeFactory.DEFAULT).getPrecision();
            }
            if (bytes != expectedBytes) {
                throw new AssertionError("Unexpected SQL binary precision " + bytes);
            }
            return bytes;
        };
    }
}
