import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;
import org.polypheny.db.sql.language.SqlDialect;
import org.polypheny.db.sql.language.util.SqlBuilder;

public class SqlSeven {
    public static LongSupplier quotedIdentifiers() {
        return projections(48);
    }

    public static LongSupplier smallProjection() {
        return projections(2);
    }

    private static LongSupplier projections(int width) {
        SqlDialect dialect = new SqlDialect(SqlDialect.EMPTY_CONTEXT.withIdentifierQuoteString("\""));
        List<List<String>> columns = new ArrayList<>();
        List<String> aliases = new ArrayList<>();
        StringBuilder reference = new StringBuilder("SELECT ");
        for (int i = 0; i < width; i++) {
            String name = i % 8 == 3 ? "field\"" + i : "field" + i;
            String alias = "projected" + i;
            columns.add(List.of("public", "orders", name));
            aliases.add(alias);
            if (i > 0) {
                reference.append(", ");
            }
            reference.append("\"public\".\"orders\".\"").append(name.replace("\"", "\"\""))
                    .append("\" AS \"").append(alias).append('"');
        }
        String expected = reference.append(" FROM \"public\".\"orders\"").toString();
        return () -> {
            long sum = 0;
            for (int stmt = 0; stmt < 32; stmt++) {
                SqlBuilder builder = new SqlBuilder(dialect, "SELECT ");
                for (int i = 0; i < width; i++) {
                    if (i > 0) {
                        builder.append(", ");
                    }
                    builder.identifier(columns.get(i)).append(" AS ").append(dialect.quoteIdentifier(aliases.get(i)));
                }
                String sql = builder.append(" FROM ").identifier("public", "orders").getSql();
                if (!expected.equals(sql)) {
                    throw new AssertionError("Wrong quoted projection");
                }
                sum += sql.hashCode();
            }
            return sum;
        };
    }
}
