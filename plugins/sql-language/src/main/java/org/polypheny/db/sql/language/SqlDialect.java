/*
 * Copyright 2019-2026 The Polypheny Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.polypheny.db.sql.language;


import com.google.common.base.Preconditions;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import lombok.NonNull;
import lombok.Value;
import lombok.With;
import lombok.experimental.NonFinal;
import lombok.extern.slf4j.Slf4j;
import org.apache.calcite.linq4j.function.Experimental;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.linq4j.tree.ParameterExpression;
import org.polypheny.db.algebra.AlgFieldCollation;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.constant.NullCollation;
import org.polypheny.db.algebra.core.Aggregate;
import org.polypheny.db.algebra.core.Filter;
import org.polypheny.db.algebra.core.Join;
import org.polypheny.db.algebra.core.Project;
import org.polypheny.db.algebra.core.Sort;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeSystem;
import org.polypheny.db.algebra.type.AlgDataTypeSystemImpl;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.nodes.TimeUnitRange;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.sql.language.dialect.JethroDataSqlDialect;
import org.polypheny.db.sql.language.dialect.JethroDataSqlDialect.JethroInfo;
import org.polypheny.db.sql.language.util.SqlBuilder;
import org.polypheny.db.sql.language.util.SqlTypeUtil;
import org.polypheny.db.sql.language.validate.SqlType;
import org.polypheny.db.type.BasicPolyType;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeFactoryImpl;
import org.polypheny.db.type.VectorType;
import org.polypheny.db.type.VectorType.ElementType;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyBlob;
import org.polypheny.db.type.entity.spatial.PolyGeometry;
import org.polypheny.db.util.temporal.DateTimeUtils;
import org.polypheny.db.util.temporal.TimeUnit;


/**
 * <code>SqlDialect</code> encapsulates the differences between dialects of SQL.
 * <p>
 * It is used by classes such as {@link SqlWriter} and {@link SqlBuilder}.
 */
@Slf4j
@Value
@NonFinal
public class SqlDialect {

    /**
     * Empty context.
     */
    public static final Context EMPTY_CONTEXT = emptyContext();
    private static final char[] HEXITS = {
            '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f',
    };
    @NonNull
    protected NullCollation nullCollation;
    @NonNull
    protected Set<SqlDbFeature> supportedFeatures = new HashSet<>();
    @NonNull
    String name;
    String identifierQuoteString;
    String identifierEndQuoteString;
    String identifierEscapedQuote;
    @NonNull
    AlgDataTypeSystem dataTypeSystem;


    /**
     * Creates a SqlDialect.
     *
     * @param context All the information necessary to create a dialect
     */
    public SqlDialect( Context context ) {
        this.name = context.name;
        this.nullCollation = context.nullCollation;
        this.dataTypeSystem = context.dataTypeSystem;
        String identifierQuoteString = context.identifierQuoteString;
        if ( identifierQuoteString != null ) {
            identifierQuoteString = identifierQuoteString.trim();
            if ( identifierQuoteString.isEmpty() ) {
                identifierQuoteString = null;
            }
        }
        this.identifierQuoteString = identifierQuoteString;
        this.identifierEndQuoteString =
                identifierQuoteString == null
                        ? null
                        : identifierQuoteString.equals( "[" )
                                ? "]"
                                : identifierQuoteString;
        this.identifierEscapedQuote =
                identifierQuoteString == null
                        ? null
                        : this.identifierEndQuoteString + this.identifierEndQuoteString;
    }


    /**
     * Creates an empty context. Use {@link #EMPTY_CONTEXT} if possible.
     */
    protected static Context emptyContext() {
        return new Context(
                "UNKNOWN",
                null,
                NullCollation.HIGH,
                AlgDataTypeSystemImpl.DEFAULT,
                JethroDataSqlDialect.JethroInfo.EMPTY );
    }


    /**
     * Returns whether the string contains any characters outside the comfortable 7-bit ASCII range (32 through 127).
     *
     * @param s String
     * @return Whether string contains any non-7-bit-ASCII characters
     */
    private static boolean containsNonAscii( String s ) {
        for ( int i = 0; i < s.length(); i++ ) {
            char c = s.charAt( i );
            if ( c < 32 || c >= 128 ) {
                return true;
            }
        }
        return false;
    }


    /**
     * Returns the type system implementation for this dialect.
     */
    public AlgDataTypeSystem getTypeSystem() {
        return dataTypeSystem;
    }


    /**
     * Encloses an identifier in quotation marks appropriate for the current SQL dialect.
     * <p>
     * For example, <code>quoteIdentifier("emp")</code> yields a string containing <code>"emp"</code> in Oracle, and a string containing
     * <code> [emp]</code> in Access.
     *
     * @param val Identifier to quote
     * @return Quoted identifier
     */
    public String quoteIdentifier( String val ) {
        if ( identifierQuoteString == null ) {
            return val; // quoting is not supported
        }
        String val2 = val.replaceAll( identifierEndQuoteString, identifierEscapedQuote );
        return identifierQuoteString + val2 + identifierEndQuoteString;
    }


    /**
     * Encloses an identifier in quotation marks appropriate for the current SQL dialect, writing the result to a {@link StringBuilder}.
     * <p>
     * For example, <code>quoteIdentifier("emp")</code> yields a string containing <code>"emp"</code> in Oracle, and a string containing
     * <code>[emp]</code> in Access.
     *
     * @param buf Buffer
     * @param val Identifier to quote
     * @return The buffer
     */
    public StringBuilder quoteIdentifier( StringBuilder buf, String val ) {
        if ( identifierQuoteString == null ) {
            buf.append( val ); // quoting is not supported
            return buf;
        }
        String val2 = val.replaceAll( identifierEndQuoteString, identifierEscapedQuote );
        buf.append( identifierQuoteString );
        buf.append( val2 );
        buf.append( identifierEndQuoteString );
        return buf;
    }


    /**
     * Quotes a multi-part identifier.
     *
     * @param buf Buffer
     * @param identifiers List of parts of the identifier to quote
     * @return The buffer
     */
    public StringBuilder quoteIdentifier( StringBuilder buf, List<String> identifiers ) {
        int i = 0;
        for ( String identifier : identifiers ) {
            if ( i != 0 || identifiers.size() != 3 || this.supportsColumnNamesWithSchema() ) {
                if ( i > 0 ) {
                    buf.append( '.' );
                }
                quoteIdentifier( buf, identifier );
            }
            i++;
        }
        return buf;
    }


    /**
     * Returns whether a given identifier needs to be quoted.
     */
    public boolean identifierNeedsToBeQuoted( String val ) {
        return !Pattern.compile( "^[A-Z_$0-9]+" ).matcher( val ).matches();
    }


    /**
     * Converts a string into a string literal. For example, <code>can't run</code> becomes <code>'can''t run'</code>.
     */
    public String quoteStringLiteral( String val ) {
        if ( containsNonAscii( val ) ) {
            final StringBuilder buf = new StringBuilder();
            quoteStringLiteralUnicode( buf, val );
            return buf.toString();
        } else {
            val = FakeUtil.replace( val, "'", "''" );
            return "'" + val + "'";
        }
    }


    public void unparseCall( SqlWriter writer, SqlCall call, int leftPrec, int rightPrec ) {
        if ( OperatorName.PI == call.getOperator().getOperatorName() ) {
            writer.literal( "PI()" );
        } else {
            ((SqlOperator) call.getOperator()).unparse( writer, call, leftPrec, rightPrec );
        }
    }


    public void unparseDateTimeLiteral( SqlWriter writer, SqlAbstractDateTimeLiteral literal, int leftPrec, int rightPrec ) {
        writer.literal( literal.toString() );
    }


    public void unparseCharStringLiteral( SqlWriter writer, PolyString value ) {
        writer.literal( value.toPrefixedString() );
    }


    public void unparseSqlDatetimeArithmetic( SqlWriter writer, SqlCall call, Kind kind, int leftPrec, int rightPrec ) {
        final SqlWriter.Frame frame = writer.startList( "(", ")" );
        ((SqlNode) call.operand( 0 )).unparse( writer, leftPrec, rightPrec );
        writer.sep( (Kind.PLUS == kind) ? "+" : "-" );
        ((SqlNode) call.operand( 1 )).unparse( writer, leftPrec, rightPrec );
        writer.endList( frame );
        //Only two parameters are present normally
        //Checking parameter count to prevent errors
        if ( call.getOperandList().size() > 2 ) {
            ((SqlNode) call.operand( 2 )).unparse( writer, leftPrec, rightPrec );
        }
    }


    /**
     * Converts an interval qualifier to a SQL string. The default implementation returns strings such as
     * <code>INTERVAL '1 2:3:4' DAY(4) TO SECOND(4)</code>.
     */
    public void unparseSqlIntervalQualifier( SqlWriter writer, SqlIntervalQualifier qualifier, AlgDataTypeSystem typeSystem ) {
        final String start = qualifier.timeUnitRange.startUnit.name();
        final int fractionalSecondPrecision = qualifier.getFractionalSecondPrecision( typeSystem );
        final int startPrecision = qualifier.getStartPrecision( typeSystem );
        if ( qualifier.timeUnitRange.startUnit == TimeUnit.SECOND ) {
            if ( !qualifier.useDefaultFractionalSecondPrecision() ) {
                final SqlWriter.Frame frame = writer.startFunCall( start );
                writer.print( startPrecision );
                writer.sep( ",", true );
                writer.print( qualifier.getFractionalSecondPrecision( typeSystem ) );
                writer.endList( frame );
            } else if ( !qualifier.useDefaultStartPrecision() ) {
                final SqlWriter.Frame frame = writer.startFunCall( start );
                writer.print( startPrecision );
                writer.endList( frame );
            } else {
                writer.keyword( start );
            }
        } else {
            if ( !qualifier.useDefaultStartPrecision() ) {
                final SqlWriter.Frame frame = writer.startFunCall( start );
                writer.print( startPrecision );
                writer.endList( frame );
            } else {
                writer.keyword( start );
            }

            if ( null != qualifier.timeUnitRange.endUnit ) {
                writer.keyword( "TO" );
                final String end = qualifier.timeUnitRange.endUnit.name();
                if ( (TimeUnit.SECOND == qualifier.timeUnitRange.endUnit) && (!qualifier.useDefaultFractionalSecondPrecision()) ) {
                    final SqlWriter.Frame frame = writer.startFunCall( end );
                    writer.print( fractionalSecondPrecision );
                    writer.endList( frame );
                } else {
                    writer.keyword( end );
                }
            }
        }
    }


    /**
     * Converts an interval literal to a SQL string. The default implementation returns strings such as
     * <code>INTERVAL '1 2:3:4' DAY(4) TO SECOND(4)</code>.
     */
    public void unparseSqlIntervalLiteral( SqlWriter writer, SqlIntervalLiteral literal, int leftPrec, int rightPrec ) {
        SqlIntervalLiteral.IntervalValue interval = (SqlIntervalLiteral.IntervalValue) literal.getValue();
        writer.keyword( "INTERVAL" );
        if ( interval.isNegative() || interval.millis < 0 || interval.months < 0 ) {
            writer.print( "-" );
        }
        String intervalStr = literal.getValue().toString();
        intervalStr = intervalStr.startsWith( "-" ) ? intervalStr.substring( 1 ) : intervalStr;
        writer.literal( "'" + intervalStr + "'" );
        unparseSqlIntervalQualifier( writer, interval.getIntervalQualifier(), AlgDataTypeSystem.DEFAULT );
    }


    /**
     * Converts a string into a unicode string literal. For example,
     * <code>can't{tab}run\</code> becomes <code>u'can''t\0009run\\'</code>.
     */
    public void quoteStringLiteralUnicode( StringBuilder buf, String val ) {
        buf.append( "u&'" );
        for ( int i = 0; i < val.length(); i++ ) {
            char c = val.charAt( i );
            if ( c < 32 || c >= 128 ) {
                buf.append( '\\' );
                buf.append( HEXITS[(c >> 12) & 0xf] );
                buf.append( HEXITS[(c >> 8) & 0xf] );
                buf.append( HEXITS[(c >> 4) & 0xf] );
                buf.append( HEXITS[c & 0xf] );
            } else if ( c == '\'' || c == '\\' ) {
                buf.append( c );
                buf.append( c );
            } else {
                buf.append( c );
            }
        }
        buf.append( "'" );
    }


    protected boolean allowsAs() {
        return true;
    }


    /**
     * Returns whether a qualified table in the FROM clause has an implicit alias which consists of just the table name.
     * <p>
     *
     * <blockquote>SELECT * FROM sales.emp</blockquote>
     *
     * is equivalent to
     *
     * <blockquote>SELECT * FROM sales.emp AS emp</blockquote>
     *
     * and therefore
     *
     * <blockquote>SELECT emp.empno FROM sales.emp</blockquote>
     *
     * is valid. But some dbs do not have an implicit alias, so the previous query it not valid; you need to write
     *
     * <blockquote>SELECT sales.emp.empno FROM sales.emp</blockquote>
     *
     * Returns true for all databases except DB2.
     */
    public boolean hasImplicitTableAlias() {
        return true;
    }


    /**
     * Converts a timestamp to a SQL timestamp literal, e.g. {@code TIMESTAMP '2009-12-17 12:34:56'}.
     * <p>
     * Timestamp values do not have a time zone. We therefore interpret them as the number of milliseconds after the UTC epoch, and the formatted
     * value is that time in UTC.
     * <p>
     * In particular,
     *
     * <blockquote><code>quoteTimestampLiteral(new Timestamp(0));</code></blockquote>
     *
     * returns {@code TIMESTAMP '1970-01-01 00:00:00'}, regardless of the JVM's time zone.
     *
     * @param timestamp Timestamp
     * @return SQL timestamp literal
     */
    public String quoteTimestampLiteral( Timestamp timestamp ) {
        final SimpleDateFormat format = new SimpleDateFormat( "'TIMESTAMP' ''yyyy-MM-DD HH:mm:SS''", Locale.ROOT );
        format.setTimeZone( DateTimeUtils.UTC_ZONE );
        return format.format( timestamp );
    }


    /**
     * Returns whether the dialect supports character set names as part of a data type, for instance {@code VARCHAR(30) CHARACTER SET `ISO-8859-1`}.
     */
    public boolean supportsCharSet() {
        return true;
    }


    public boolean supportsAggregateFunction( Kind kind ) {
        return switch ( kind ) {
            case COUNT, SUM, SUM0, MIN, MAX -> true;
            default -> false;
        };
    }


    /**
     * Returns whether this dialect supports window functions (OVER clause).
     */
    public boolean supportsWindowFunctions() {
        return true;
    }


    /**
     * Returns whether this dialect supports nested arrays
     */
    public boolean supportsNestedArrays() {
        return false;
    }


    public boolean supportsArrays() {
        return false;
    }


    /**
     * Returns whether this dialect supports column names of level 3 (SchemaName.TableName.ColumnName).
     */
    public boolean supportsColumnNamesWithSchema() {
        return true;
    }


    public CalendarPolicy getCalendarPolicy() {
        return CalendarPolicy.NULL;
    }


    public SqlNode getCastSpec( AlgDataType type ) {
        if ( type instanceof BasicPolyType ) {
            int precision = type.getPrecision();
            if ( type.getPolyType() == PolyType.JSON ) {
                precision = 2024;
                type = new PolyTypeFactoryImpl( AlgDataTypeSystem.DEFAULT ).createPolyType( PolyType.VARCHAR, precision );
            }
            if ( type.getPolyType() == PolyType.NODE ) {
                precision = 2024;
                type = new PolyTypeFactoryImpl( AlgDataTypeSystem.DEFAULT ).createPolyType( PolyType.VARCHAR, precision );
            }

            if ( List.of( PolyType.JSON, PolyType.NODE, PolyType.GEOMETRY ).contains( type.getPolyType() ) ) {
                precision = 2024;
                type = new PolyTypeFactoryImpl( AlgDataTypeSystem.DEFAULT ).createPolyType( PolyType.VARCHAR, precision );
            }

            switch ( type.getPolyType() ) {
                case JSON:
                case VARCHAR:
                    // if needed, adjust varchar length to max length supported by the system
                    int maxPrecision = getTypeSystem().getMaxPrecision( type.getPolyType() );
                    if ( type.getPrecision() > maxPrecision ) {
                        precision = maxPrecision;
                    }
            }
            return new SqlDataTypeSpec(
                    new SqlIdentifier( type.getPolyType().name(), ParserPos.ZERO ),
                    precision,
                    type.getScale(),
                    null,
                    ///type.getCharset() != null && supportsCharSet()
                    //        ? type.getCharset().name()
                    //        : null,
                    null,
                    ParserPos.ZERO );
        } else if ( type.getPolyType() == PolyType.MAP ) {
            //int precision = 2024;
            type = new PolyTypeFactoryImpl( AlgDataTypeSystem.DEFAULT ).createPolyType( PolyType.BINARY );
        }
        return (SqlNode) SqlTypeUtil.convertTypeToSpec( type );
    }


    /**
     * Returns the cast type for a bound parameter in generated SQL.
     */
    public SqlNode getParameterCastSpec( AlgDataType type ) {
        return getCastSpec( type );
    }


    /**
     * Returns whether this dialect can evaluate the call in a pushed-down JDBC plan.
     */
    public boolean supportsRexCall( AlgNode alg, RexCall rexCall ) {
        if ( rexCall.getOperator().getOperatorName() == OperatorName.CASE_INSENSITIVE_KEY ) {
            return false;
        }
        // Joins use a separate SQL renderer. Scalar filters and DML predicates go through rewriteRexCall.
        return !isTextEquality( rexCall ) || (!(alg instanceof Join) && supportsExactTextEquality());
    }


    /** Whether this dialect preserves character equality for scalar comparisons, including bound parameters. */
    protected boolean supportsExactTextEquality() {
        return false;
    }


    protected static boolean isTextEquality( RexCall call ) {
        return switch ( call.getKind() ) {
            case EQUALS, NOT_EQUALS, IS_DISTINCT_FROM, IS_NOT_DISTINCT_FROM ->
                    call.getOperands().stream().anyMatch( operand -> PolyType.TEXT_TYPES.contains( operand.getType().getPolyType() ) );
            default -> false;
        };
    }


    /** Returns whether the store can raise this error only when the expression is evaluated. */
    public boolean supportsDeferredError( RexCall rexCall ) {
        return false;
    }


    /**
     * Rewrites a generated SQL call using the logical operand types available in its Rex call.
     */
    public SqlCall rewriteRexCall( RexCall rexCall, SqlCall sqlCall ) {
        return sqlCall;
    }


    /**
     * Rewrite SINGLE_VALUE into expression based on database variants
     * E.g. HSQLDB, MYSQL, ORACLE, etc
     */
    public SqlNode rewriteSingleValueExpr( SqlNode aggCall ) {
        if ( log.isDebugEnabled() ) {
            log.debug( "SINGLE_VALUE rewrite not supported for {}", name );
        }
        return aggCall;
    }


    public String timeUnitName( TimeUnitRange unit ) {
        return unit.name();
    }


    /**
     * Returns the SqlNode for emulating the null direction for the given field or <code>null</code> if no emulation needs to be done.
     *
     * @param node The SqlNode representing the expression
     * @param nullsFirst Whether nulls should come first
     * @param desc Whether the sort direction is {@link AlgFieldCollation.Direction#DESCENDING} or {@link AlgFieldCollation.Direction#STRICTLY_DESCENDING}
     * @return A SqlNode for null direction emulation or <code>null</code> if not required
     */
    public SqlNode emulateNullDirection( SqlNode node, boolean nullsFirst, boolean desc ) {
        return null;
    }


    protected SqlNode emulateNullDirectionWithIsNull( SqlNode node, boolean nullsFirst, boolean desc ) {
        // No need for emulation if the nulls will anyways come out the way we want them based on "nullsFirst" and "desc".
        if ( nullCollation.isDefaultOrder( nullsFirst, desc ) ) {
            return null;
        }

        node = (SqlNode) OperatorRegistry.get( OperatorName.IS_NULL ).createCall( ParserPos.ZERO, node );
        if ( nullsFirst ) {
            node = (SqlNode) OperatorRegistry.get( OperatorName.DESC ).createCall( ParserPos.ZERO, node );
        }
        return node;
    }


    /**
     * Converts an offset and fetch into SQL.
     * <p>
     * At least one of {@code offset} and {@code fetch} must be provided.
     * <p>
     * Common options:
     * <ul>
     * <li>{@code OFFSET offset ROWS FETCH NEXT fetch ROWS ONLY} (ANSI standard SQL, Oracle, PostgreSQL, and the default)</li>
     * <li>{@code LIMIT fetch OFFSET offset} (Apache Hive, MySQL, Redshift)</li>
     * </ul>
     *
     * @param writer Writer
     * @param offset Number of rows to skip before emitting, or null
     * @param fetch Number of rows to fetch, or null
     * @see #unparseFetchUsingAnsi(SqlWriter, SqlNode, SqlNode)
     * @see #unparseFetchUsingLimit(SqlWriter, SqlNode, SqlNode)
     */
    public void unparseOffsetFetch( SqlWriter writer, SqlNode offset, SqlNode fetch ) {
        unparseFetchUsingAnsi( writer, offset, fetch );
    }


    /**
     * Unparses offset/fetch using ANSI standard "OFFSET offset ROWS FETCH NEXT fetch ROWS ONLY" syntax.
     */
    protected final void unparseFetchUsingAnsi( SqlWriter writer, SqlNode offset, SqlNode fetch ) {
        Preconditions.checkArgument( fetch != null || offset != null );
        if ( offset != null ) {
            writer.newlineAndIndent();
            final SqlWriter.Frame offsetFrame = writer.startList( SqlWriter.FrameTypeEnum.OFFSET );
            writer.keyword( "OFFSET" );
            offset.unparse( writer, -1, -1 );
            writer.keyword( "ROWS" );
            writer.endList( offsetFrame );
        }
        if ( fetch != null ) {
            writer.newlineAndIndent();
            final SqlWriter.Frame fetchFrame = writer.startList( SqlWriter.FrameTypeEnum.FETCH );
            writer.keyword( "FETCH" );
            writer.keyword( "NEXT" );
            fetch.unparse( writer, -1, -1 );
            writer.keyword( "ROWS" );
            writer.keyword( "ONLY" );
            writer.endList( fetchFrame );
        }
    }


    /**
     * Unparses offset/fetch using "LIMIT fetch OFFSET offset" syntax.
     */
    protected final void unparseFetchUsingLimit( SqlWriter writer, SqlNode offset, SqlNode fetch ) {
        Preconditions.checkArgument( fetch != null || offset != null );
        if ( fetch != null ) {
            writer.newlineAndIndent();
            final SqlWriter.Frame fetchFrame = writer.startList( SqlWriter.FrameTypeEnum.FETCH );
            writer.keyword( "LIMIT" );
            fetch.unparse( writer, -1, -1 );
            writer.endList( fetchFrame );
        }
        if ( offset != null ) {
            writer.newlineAndIndent();
            final SqlWriter.Frame offsetFrame = writer.startList( SqlWriter.FrameTypeEnum.OFFSET );
            writer.keyword( "OFFSET" );
            offset.unparse( writer, -1, -1 );
            writer.endList( offsetFrame );
        }
    }


    /**
     * Returns whether the dialect supports nested aggregations, for instance {@code SELECT SUM(SUM(1)) }.
     */
    public boolean supportsNestedAggregations() {
        return true;
    }


    /**
     * Returns whether NULL values are sorted first or last, in this dialect, in an ORDER BY item of a given direction.
     */
    public AlgFieldCollation.NullDirection defaultNullDirection( AlgFieldCollation.Direction direction ) {
        return switch ( direction ) {
            case ASCENDING, STRICTLY_ASCENDING -> nullCollation.last( false )
                    ? AlgFieldCollation.NullDirection.LAST
                    : AlgFieldCollation.NullDirection.FIRST;
            case DESCENDING, STRICTLY_DESCENDING -> nullCollation.last( true )
                    ? AlgFieldCollation.NullDirection.LAST
                    : AlgFieldCollation.NullDirection.FIRST;
            default -> AlgFieldCollation.NullDirection.UNSPECIFIED;
        };
    }


    /**
     * Returns whether the dialect supports VALUES in a sub-query with and an "AS t(column, ...)" values to define column names.
     * <p>
     * Currently, only Oracle does not. For this, we generate "SELECT v0 AS c0, v1 AS c1 ... UNION ALL ...". We may need to refactor this method when we
     * support VALUES for other dialects.
     */
    @Experimental
    public boolean supportsAliasedValues() {
        return true;
    }


    public String getArrayComponentTypeString( SqlType type ) {
        return type.name();
    }


    public boolean supportsBinaryStream() {
        return true;
    }


    public boolean supportsIsBoolean() {
        return true;
    }


    public boolean supportsGeoJson() {
        return false;
    }


    public boolean supportsPostGIS() {
        return false;
    }


    public List<OperatorName> supportedGeoFunctions() {
        return List.of();
    }


    public List<OperatorName> supportedKnnFunctions() {
        return List.of();
    }


    public boolean supportsVector() {
        return false;
    }


    public boolean supportsComplexBinary() {
        return true;
    }


    /**
     * Returns whether this dialect supports a specific database feature (e.g., pgvector for PostgreSQL).
     * Override in dialect to use.
     */
    public boolean supportsFeature( SqlDbFeature feature ) {
        return false;
    }


    public void addSupportedFeatures( Set<SqlDbFeature> features ) {
        supportedFeatures.addAll( features );
    }


    public Set<SqlDbFeature> getSupportedFeatures() {
        return Collections.unmodifiableSet( supportedFeatures );
    }


    public Expression handleRetrieval( AlgDataType fieldType, Expression child, ParameterExpression resultSet_, int index ) {
        final String methodName = fieldType.isNullable() ? "ofNullable" : "of";
        return switch ( fieldType.getPolyType() ) {
            case FILE, AUDIO, VIDEO, IMAGE -> Expressions.call( PolyBlob.class, methodName, Expressions.convert_( child, byte[].class ) );
            case TEXT -> Expressions.call( PolyString.class, methodName, Expressions.convert_( child, String.class ) );
            case VARBINARY -> Expressions.call( PolyBinary.class, "fromTypedJson", Expressions.convert_( child, String.class ), Expressions.constant( PolyBinary.class ) );
            case GEOMETRY -> Expressions.call( PolyGeometry.class, fieldType.isNullable() ? "ofNullable" : "of", Expressions.convert_( child, String.class ) );
            default -> child;
        };

    }


    public SqlNode rewriteMinMax( SqlNode node ) {
        return node;
    }


    public boolean supportsProject( Project project ) {
        return true;
    }


    public boolean supportsFilter( Filter filter ) {
        return true;
    }


    public boolean supportsSort( Sort sort ) {
        return true;
    }


    public boolean supportsAggregate( Aggregate aggregate ) {
        return true;
    }


    public boolean supportsJoin( Join join ) {
        return true;
    }


    /**
     * Some databases handle UTC time incorrectly and shift the time by the timezone offset.
     */
    public boolean handlesUtcIncorrectly() {
        return false;
    }


    /**
     * Some adapters support different handling for missing length parameters.
     * Like they allow for VARCHAR instead of VARCHAR(length) or VARCHAR VARYING if no length is provided.
     *
     * @param type the type for which a length is supported but not provided.
     * @return the handling used if no length is provided, empty if no handling is necessary.
     */
    public Optional<String> handleMissingLength( PolyType type ) {
        return Optional.empty();
    }


    public IntervalParameterStrategy getIntervalParameterStrategy() {
        return IntervalParameterStrategy.CAST;
    }


    /**
     * Override this to provide a custom Linq4j Expression when the JDBC driver does not
     * support standard {@code java.sql.Array} retrieval for a specific column type.
     *
     * <p>If {@link Optional#empty()} is returned, the caller falls back to the default
     * {@code getArray()} path. Any returned expression must evaluate to a
     * {@code Collection<? extends PolyValue>} suitable for {@link PolyList#of}.
     */
    public Optional<Expression> getCustomArrayRetrievalExpression( ParameterExpression resultSet, int i, AlgDataType fieldType ) {
        return Optional.empty();
    }


    /**
     * Dialect specific setup on new connection, e.g. register certain non-standard types.
     */
    public void initializeConnection( java.sql.Connection conn ) throws java.sql.SQLException {

    }


    /**
     * Returns whether the underlying database supports a vector with the given {@link ElementType}.
     */
    public boolean vectorPushdownTypeIsPresent( VectorType.ElementType vectorType ) {
        return false;
    }


    /**
     * <p>Takes a vector type, i.e. the {@link ElementType} of a vector and returns the database specific object for that vector type.</p>
     * <p>Each dialect needs to overwrite this method, if providing dedicated vectors requiring non-standard vector database objects, in order to implement correct handling.</p>
     * <p>It is strongly advised to first check {@link SqlDialect#vectorPushdownTypeIsPresent(ElementType)} since otherwise the object will be null.</p>
     *
     * @param vectorType The type of the vector elements.
     * @param vectorAsList A {@link PolyList} representing the vector values.
     * @return The database specific representation of the vector. Can be {@code null}.
     */
    public Object getVectorDbObject( VectorType.ElementType vectorType, PolyList<PolyValue> vectorAsList ) {
        return null;
    }


    /**
     * <p>Takes a vector type, i.e. the {@link ElementType} and returns the type string of the vector type.</p>
     * <p>Each dialect needs to overwrite this method, if providing dedicated vectors with non-standard type definitions, in order to implement correct handling.</p>
     * <p>It is strongly advised to first check {@link SqlDialect#vectorPushdownTypeIsPresent(ElementType)} since otherwise the string will be null.</p>
     *
     * @param vectorType the element type of the vector indicating the vector type
     * @return type string of the vector type
     */
    public String getTypeString( VectorType.ElementType vectorType ) {
        return null;
    }


    /**
     * Returns a SqlNode that represents a vector literal for this dialect.
     * Returns null if the dialect does not have a special syntax for vectors.
     */
    public SqlNode getVectorLiteral( VectorType vectorType, PolyList<PolyValue> vectorAsList, ParserPos pos ) {
        return null;
    }


    public enum IntervalParameterStrategy {CAST, MULTIPLICATION, NONE}


    /**
     * Whether this JDBC driver needs you to pass a Calendar object to methods such as {@link ResultSet#getTimestamp(int, java.util.Calendar)}.
     */
    public enum CalendarPolicy {
        NONE,
        NULL,
        LOCAL,
        DIRECT,
        SHIFT
    }


    /**
     * A few utility functions copied from org.polypheny.db.util.Util. We have copied them because we wish to keep SqlDialect's dependencies to a minimum.
     */
    public static class FakeUtil {


        /**
         * Replaces every occurrence of <code>find</code> in <code>s</code> with <code>replace</code>.
         */
        public static String replace( String s, String find, String replace ) {
            // let's be optimistic
            int found = s.indexOf( find );
            if ( found == -1 ) {
                return s;
            }
            StringBuilder sb = new StringBuilder( s.length() );
            int start = 0;
            for ( ; ; ) {
                for ( ; start < found; start++ ) {
                    sb.append( s.charAt( start ) );
                }
                if ( found == s.length() ) {
                    break;
                }
                sb.append( replace );
                start += find.length();
                found = s.indexOf( find, start );
                if ( found == -1 ) {
                    found = s.length();
                }
            }
            return sb.toString();
        }

    }


    /**
     * Information for creating a dialect.
     * <p>
     * It is immutable; to "set" a property, call one of the "with" methods, which returns a new context with the desired property value.
     */

    @With
    public record Context(
            @NonNull String name,
            String identifierQuoteString,
            @NonNull NullCollation nullCollation,
            @NonNull AlgDataTypeSystem dataTypeSystem,
            @NonNull JethroInfo jethroInfo
    ) {

    }

}
