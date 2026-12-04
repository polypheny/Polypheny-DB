/*
 * Copyright 2019-2024 The Polypheny Project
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

package org.polypheny.db.hsqldb.stores;


import com.google.common.io.CharStreams;
import java.util.Objects;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.ParameterExpression;
import org.hsqldb.jdbc.JDBCClobClient;
import org.hsqldb.types.BinaryType;
import org.hsqldb.types.CharacterType;
import org.hsqldb.types.Type;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.FunctionCategory;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.constant.NullCollation;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.nodes.TimeUnitRange;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexUtil;
import org.polypheny.db.sql.language.SqlBasicCall;
import org.polypheny.db.sql.language.SqlCall;
import org.polypheny.db.sql.language.SqlDataTypeSpec;
import org.polypheny.db.sql.language.SqlDialect;
import org.polypheny.db.sql.language.SqlFunction;
import org.polypheny.db.sql.language.SqlIdentifier;
import org.polypheny.db.sql.language.SqlLiteral;
import org.polypheny.db.sql.language.SqlNode;
import org.polypheny.db.sql.language.SqlNodeList;
import org.polypheny.db.sql.language.SqlWriter;
import org.polypheny.db.sql.language.fun.SqlCase;
import org.polypheny.db.sql.language.fun.SqlFloorFunction;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeUtil;


/**
 * A <code>SqlDialect</code> implementation for the Hsqldb database.
 */
@Slf4j
public class HsqldbSqlDialect extends SqlDialect {

    // VARCHAR remains indexable and uses HSQLDB's full character capacity for logical TEXT.
    static final String TEXT_TYPE = "VARCHAR(" + CharacterType.maxCharPrecision + ")";

    private static final SqlFunction REGEXP_SUBSTRING = new SqlFunction(
            "REGEXP_SUBSTRING", Kind.OTHER_FUNCTION, null, null, null, FunctionCategory.SYSTEM );

    public static final SqlDialect DEFAULT = new HsqldbSqlDialect(
            EMPTY_CONTEXT
                    .withNullCollation( NullCollation.HIGH )
                    .withIdentifierQuoteString( "\"" ) );
    public static final int SUBSTITUTION_LENGTH = 20000;


    /**
     * Creates an HsqldbSqlDialect.
     */
    public HsqldbSqlDialect( Context context ) {
        super( context );
    }


    @Override
    public boolean supportsCharSet() {
        return false;
    }


    @Override
    public boolean supportsWindowFunctions() {
        return false;
    }


    @Override
    public boolean supportsRexCall( AlgNode alg, RexCall rexCall ) {
        // Native character widths and offsets count UTF-16 units and can split a surrogate pair.
        OperatorName op = rexCall.getOperator().getOperatorName();
        return op != OperatorName.CHAR_LENGTH && op != OperatorName.CHARACTER_LENGTH
                && !(op == OperatorName.SUBSTRING && PolyTypeUtil.inCharFamily( rexCall.getOperands().get( 0 ).getType() ))
                && (!RexUtil.changesCharacterWidth( rexCall ) || canTruncateVarcharNatively( rexCall.getType() ))
                && !RexUtil.isTimeToTimestampCast( rexCall ) && super.supportsRexCall( alg, rexCall );
    }


    private static boolean canTruncateVarcharNatively( AlgDataType target ) {
        // REGEXP_SUBSTRING returns HSQLDB's default VARCHAR, whose precision is in UTF-16 units.
        return target.getPolyType() == PolyType.VARCHAR && 2L * target.getPrecision() <= Type.SQL_VARCHAR_DEFAULT.precision;
    }


    @Override
    public boolean prefersPrimaryKeyLookupJoin() {
        // HSQLDB materializes derived join inputs and can follow their written order.
        return true;
    }


    @Override
    public IntervalParameterStrategy getIntervalParameterStrategy() {
        return IntervalParameterStrategy.NONE;
    }


    @Override
    public SqlNode getParameterCastSpec( AlgDataType type ) {
        if ( type.getPrecision() >= 0 && (type.getPolyType() == PolyType.CHAR || type.getPolyType() == PolyType.VARCHAR) ) {
            // A parameter already has its logical value. Leave room for supplementary characters without adding padding.
            int width = (int) Math.min( CharacterType.maxCharPrecision, Math.max( 1L, 2L * type.getPrecision() ) );
            return new SqlDataTypeSpec( new SqlIdentifier( PolyType.VARCHAR.name(), ParserPos.ZERO ), width, -1, null, null, ParserPos.ZERO );
        }
        return super.getParameterCastSpec( type );
    }


    @Override
    public SqlCall rewriteRexCall( RexCall rexCall, SqlCall sqlCall ) {
        AlgDataType target = rexCall.getType();
        if ( rexCall.isA( Kind.CAST ) && target.getPolyType() == PolyType.VARCHAR && target.getPrecision() >= 0
                && PolyTypeUtil.inCharFamily( rexCall.getOperands().get( 0 ).getType() ) ) {
            if ( RexUtil.changesCharacterWidth( rexCall ) ) {
                // HSQLDB's regex dot matches a whole Unicode code point. DOTALL includes all line terminators.
                String prefix = "(?s)^.{0," + target.getPrecision() + "}";
                return (SqlCall) REGEXP_SUBSTRING.createCall( sqlCall.getPos(), sqlCall.operand( 0 ), SqlLiteral.createCharString( prefix, sqlCall.getPos() ) );
            }
            // Even a logically widening VARCHAR cast could truncate a supplementary character in HSQLDB.
            sqlCall.setOperand( 1, getParameterCastSpec( target ) );
        }
        return sqlCall;
    }


    @Override
    public SqlNode getCastSpec( AlgDataType type ) {
        String castSpec;
        switch ( type.getPolyType() ) {
            case ARRAY:
                // We need to flag the type with an underscore to flag the type (the underscore is removed in the unparse method)
                castSpec = "_LONGVARCHAR";
                break;
            case TEXT:
                castSpec = "_" + TEXT_TYPE;
                break;
            case VARCHAR:
            case VARBINARY:
                if ( type.getPrecision() == -1 ) {
                    long maxPrecision = type.getPolyType() == PolyType.VARCHAR ? CharacterType.maxCharPrecision : BinaryType.maxBinaryPrecision;
                    castSpec = "_" + type.getPolyType().getName() + "(" + maxPrecision + ")";
                    break;
                } else {
                    return super.getCastSpec( type );
                }
            case FILE:
            case IMAGE:
            case VIDEO:
            case AUDIO:
                // We need to flag the type with an underscore to flag the type (the underscore is removed in the unparse method)
                castSpec = "_BLOB";
                break;
            case INTERVAL:
                castSpec = "_INTERVAL";
                break;
            default:
                return super.getCastSpec( type );
        }

        return new SqlDataTypeSpec( new SqlIdentifier( castSpec, ParserPos.ZERO ), -1, -1, null, null, ParserPos.ZERO );
    }


    @Override
    public void unparseCall( SqlWriter writer, SqlCall call, int leftPrec, int rightPrec ) {
        if ( Objects.requireNonNull( call.getKind() ) == Kind.FLOOR ) {
            if ( call.operandCount() != 2 ) {
                super.unparseCall( writer, call, leftPrec, rightPrec );
                return;
            }

            final SqlLiteral timeUnitNode = call.operand( 1 );
            final TimeUnitRange timeUnit = timeUnitNode.value.asSymbol().asEnum( TimeUnitRange.class );

            final String translatedLit = convertTimeUnit( timeUnit );
            SqlCall call2 = SqlFloorFunction.replaceTimeUnitOperand( call, translatedLit, timeUnitNode.getPos() );
            SqlFloorFunction.unparseDatetimeFunction( writer, call2, "TRUNC", true );
        } else {
            super.unparseCall( writer, call, leftPrec, rightPrec );
        }
    }


    @Override
    public Expression handleRetrieval( AlgDataType fieldType, Expression child, ParameterExpression resultSet_, int index ) {
        return super.handleRetrieval( fieldType, child, resultSet_, index );
    }


    @SuppressWarnings("unused")
    public static String toString( JDBCClobClient client ) {
        if ( client == null ) {
            return null;
        }
        try {
            return CharStreams.toString( client.getCharacterStream() );
        } catch ( Exception e ) {
            throw new GenericRuntimeException( e );
        }
    }


    @Override
    public void unparseOffsetFetch( SqlWriter writer, SqlNode offset, SqlNode fetch ) {
        unparseFetchUsingLimit( writer, offset, fetch );
    }


    @Override
    public Optional<String> handleMissingLength( PolyType type ) {
        return switch ( type ) {
            case VARCHAR, VARBINARY, BINARY -> Optional.of( "(" + SUBSTITUTION_LENGTH + ")" );
            default -> Optional.empty();
        };
    }


    @Override
    public SqlNode rewriteSingleValueExpr( SqlNode aggCall ) {
        final SqlNode operand = ((SqlBasicCall) aggCall).operand( 0 );
        final SqlLiteral nullLiteral = SqlLiteral.createNull( ParserPos.ZERO );
        final SqlNode unionOperand = (SqlNode) OperatorRegistry.get( OperatorName.VALUES ).createCall( ParserPos.ZERO, SqlLiteral.createApproxNumeric( "0", ParserPos.ZERO ) );
        // For hsqldb, generate
        //   CASE COUNT(*)
        //   WHEN 0 THEN NULL
        //   WHEN 1 THEN MIN(<result>)
        //   ELSE (VALUES 1 UNION ALL VALUES 1)
        //   END
        final SqlNode caseExpr =
                new SqlCase(
                        ParserPos.ZERO,
                        (SqlNode) OperatorRegistry.get( OperatorName.COUNT ).createCall( ParserPos.ZERO, operand ),
                        SqlNodeList.of(
                                SqlLiteral.createExactNumeric( "0", ParserPos.ZERO ),
                                SqlLiteral.createExactNumeric( "1", ParserPos.ZERO ) ),
                        SqlNodeList.of(
                                nullLiteral,
                                (SqlNode) OperatorRegistry.get( OperatorName.MIN ).createCall( ParserPos.ZERO, operand ) ),
                        (SqlNode) OperatorRegistry.get( OperatorName.SCALAR_QUERY ).createCall(
                                ParserPos.ZERO,
                                OperatorRegistry.get( OperatorName.UNION_ALL ).createCall( ParserPos.ZERO, unionOperand, unionOperand ) ) );

        log.debug( "SINGLE_VALUE rewritten into [{}]", caseExpr );

        return caseExpr;
    }


    private static String convertTimeUnit( TimeUnitRange unit ) {
        return switch ( unit ) {
            case YEAR -> "YYYY";
            case MONTH -> "MM";
            case DAY -> "DD";
            case WEEK -> "WW";
            case HOUR -> "HH24";
            case MINUTE -> "MI";
            case SECOND -> "SS";
            default -> throw new AssertionError( "could not convert time unit to HSQLDB equivalent: " + unit );
        };
    }


    @Override
    public String timeUnitName( TimeUnitRange unit ) {
        return switch ( unit ) {
            case YEAR -> "YEAR";
            case MONTH -> "MONTH";
            case DAY -> "DAY";
            case HOUR -> "HOUR";
            case MINUTE -> "MINUTE";
            case SECOND -> "SECOND";
            case WEEK -> "WEEK_OF_YEAR";
            case DOW -> "DAY_OF_WEEK";
            case QUARTER -> "QUARTER";
            case DOY -> "DAY_OF_YEAR";
            default -> throw new AssertionError( "could not convert time unit to HSQLDB equivalent: " + unit );
        };
    }

}

