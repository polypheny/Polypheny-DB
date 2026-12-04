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
 *
 * This file incorporates code covered by the following terms:
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.polypheny.db.adapter.jdbc;


import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.calcite.linq4j.function.Function1;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.apache.calcite.linq4j.tree.ConstantExpression;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.linq4j.tree.ParameterExpression;
import org.apache.calcite.linq4j.tree.Primitive;
import org.apache.calcite.linq4j.tree.Types;
import org.apache.calcite.linq4j.tree.UnaryExpression;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.adapter.DataStore;
import org.polypheny.db.adapter.jdbc.JdbcRules.JdbcProject;
import org.polypheny.db.adapter.jdbc.JdbcRules.JdbcTableModify;
import org.polypheny.db.adapter.jdbc.connection.ConnectionHandler;
import org.polypheny.db.algebra.AbstractAlgNode;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.InsertSourceOrdinals;
import org.polypheny.db.algebra.convert.ConverterImpl;
import org.polypheny.db.algebra.enumerable.EnumerableAlg;
import org.polypheny.db.algebra.enumerable.EnumerableAlgImplementor;
import org.polypheny.db.algebra.enumerable.EnumerableConvention;
import org.polypheny.db.algebra.enumerable.JavaTupleFormat;
import org.polypheny.db.algebra.enumerable.PhysType;
import org.polypheny.db.algebra.enumerable.PhysTypeImpl;
import org.polypheny.db.algebra.metadata.AlgMetadataQuery;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.functions.Functions;
import org.polypheny.db.functions.TemporalFunctions;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgOptCost;
import org.polypheny.db.plan.AlgPlanner;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.runtime.Hook;
import org.polypheny.db.schema.Schemas;
import org.polypheny.db.sql.language.SqlDataTypeSpec;
import org.polypheny.db.sql.language.SqlDialect;
import org.polypheny.db.sql.language.SqlDialect.CalendarPolicy;
import org.polypheny.db.sql.language.SqlIdentifier;
import org.polypheny.db.sql.language.SqlNode;
import org.polypheny.db.sql.language.SqlNodeList;
import org.polypheny.db.sql.language.SqlSelect;
import org.polypheny.db.sql.language.util.SqlString;
import org.polypheny.db.type.ArrayType;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.VectorType;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyDefaults;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyFloat;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.type.entity.temporal.PolyDate;
import org.polypheny.db.type.entity.temporal.PolyTime;
import org.polypheny.db.type.entity.temporal.PolyTimestamp;
import org.polypheny.db.util.BuiltInMethod;
import org.polypheny.db.util.temporal.DateTimeUtils;


/**
 * Relational expression representing a scan of a table in a JDBC data source.
 */
@Slf4j
public class JdbcToEnumerableConverter extends ConverterImpl implements EnumerableAlg {

    @SuppressWarnings("unused")
    public static final Calendar utc = Calendar.getInstance( TimeZone.getTimeZone( "UTC" ) );

    public static final Calendar local = Calendar.getInstance( TemporalFunctions.LOCAL_TZ );
    public static final Method JDBC_SCHEMA_GET_CONNECTION_HANDLER_METHOD = Types.lookupMethod(
            JdbcSchema.class,
            "getConnectionHandler",
            DataContext.class );
    public static final Method RESULT_SET_ENUMERABLE_SET_TIMEOUT_METHOD = Types.lookupMethod(
            ResultSetEnumerable.class,
            "setTimeout",
            DataContext.class );
    public static final Method RESULT_SET_ENUMERABLE_OF_METHOD = Types.lookupMethod(
            ResultSetEnumerable.class,
            "of",
            ConnectionHandler.class,
            String.class,
            Function1.class );
    public static final Method RESULT_SET_ENUMERABLE_OF_PREPARED_METHOD = Types.lookupMethod(
            ResultSetEnumerable.class,
            "of",
            ConnectionHandler.class,
            String.class,
            Function1.class,
            ResultSetEnumerable.PreparedStatementEnricher.class );
    public static final Method CREATE_ENRICHER_METHOD = Types.lookupMethod(
            ResultSetEnumerable.class,
            "createEnricher",
            Integer[].class,
            DataContext.class );
    private static final Expression UTC_EXPRESSION = Expressions.field( null, JdbcToEnumerableConverter.class, "utc" );


    private final List<AlgDataTypeField> insertTargetFields;
    private final Set<Long> nativeTemporalFields;


    protected JdbcToEnumerableConverter( AlgCluster cluster, AlgTraitSet traits, AlgNode input ) {
        this( cluster, traits, input, List.of(), Set.of() );
    }


    private JdbcToEnumerableConverter( AlgCluster cluster, AlgTraitSet traits, AlgNode input, List<AlgDataTypeField> insertTargetFields,
            Set<Long> nativeTemporalFields ) {
        super( cluster, ConventionTraitDef.INSTANCE, traits, input );
        this.insertTargetFields = List.copyOf( insertTargetFields );
        this.nativeTemporalFields = Set.copyOf( nativeTemporalFields );
    }


    public static Optional<AlgNode> readInsertSource( long adapterId, AlgNode physicalInsert, List<AlgDataTypeField> targetFields,
            Set<Long> nativeTemporalFields ) {
        if ( physicalInsert instanceof JdbcToEnumerableConverter converter && converter.getInput() instanceof JdbcTableModify insert
                && insert.isInsert() && insert.getEntity().adapterId == adapterId
                && insert.getInput().getTupleType().getFieldCount() == targetFields.size() ) {
            return Optional.of( new JdbcToEnumerableConverter( converter.getCluster(), converter.getTraitSet(), insert.getInput(), targetFields, nativeTemporalFields ) );
        }
        return Optional.empty();
    }


    public static Optional<InsertSourceOrdinals> markInsertSource( AlgNode source, int firstOrdinal, List<AlgDataTypeField> identityFields ) {
        if ( !(source instanceof JdbcToEnumerableConverter converter) ) {
            return Optional.empty();
        }
        InsertSourceOrdinals nativeSource = InsertSourceOrdinals.add(
                converter.getInput(), firstOrdinal, identityFields, JdbcProject::create, (input, ordinal) -> Optional.empty() );
        return Optional.of( new InsertSourceOrdinals(
                new JdbcToEnumerableConverter( converter.getCluster(), converter.getTraitSet(), nativeSource.plan(),
                        converter.insertTargetFields, converter.nativeTemporalFields ),
                nativeSource.branchCount() ) );
    }


    @Override
    protected AlgDataType deriveRowType() {
        if ( insertTargetFields.isEmpty() ) {
            return super.deriveRowType();
        }
        AlgDataTypeFactory factory = getCluster().getTypeFactory();
        var output = factory.builder();
        List<AlgDataTypeField> source = getInput().getTupleType().getFields();
        for ( int i = 0; i < source.size(); i++ ) {
            AlgDataTypeField field = source.get( i );
            AlgDataType type = field.getType();
            if ( i < insertTargetFields.size() ) {
                AlgDataType target = insertTargetFields.get( i ).getType();
                if ( DataStore.isInsertSourceAssignmentType( target.getPolyType() ) ) {
                    type = factory.createTypeWithNullability( target, true );
                }
            }
            output.add( field.getId(), field.getName(), field.getPhysicalName(), type );
        }
        return output.build();
    }


    public static AlgNode create( PolyAlgArgs args, List<AlgNode> children, AlgCluster cluster ) {
        return new JdbcToEnumerableConverter( cluster, children.get( 0 ).getTraitSet().replace( EnumerableConvention.INSTANCE ), children.get( 0 ) );
    }


    @NonNull
    private static Expression getPreprocessArrayExpression( ParameterExpression resultSet_, int i, SqlDialect dialect, AlgDataType fieldType ) {
        Optional<Expression> arrayRetrieval = dialect.getCustomArrayRetrievalExpression( resultSet_, i, fieldType );
        if ( fieldType instanceof VectorType && arrayRetrieval.isPresent() ) {
            Expression parsed = arrayRetrieval.get();
            return Expressions.condition(
                    Expressions.call( resultSet_, "wasNull" ),
                    Expressions.constant( null ),
                    parsed );
        }
        if ( (dialect.supportsArrays() && (fieldType.unwrapOrThrow( ArrayType.class ).getDimension() == 1 || dialect.supportsNestedArrays())) ) {
            ParameterExpression argument = Expressions.parameter( Object.class );

            AlgDataType componentType = fieldType.getComponentType();
            int depth = 1;
            while ( componentType.getComponentType() != null ) {
                componentType = componentType.getComponentType();
                depth++;
            }

            return Expressions.call(
                    BuiltInMethod.JDBC_DEEP_ARRAY_TO_POLY_LIST.method,
                    Expressions.call( resultSet_, "getArray", Expressions.constant( i + 1 ) ),
                    Expressions.lambda( getOfPolyExpression( componentType, argument, resultSet_, i, dialect ), argument ),
                    Expressions.constant( depth )
            );
        }
        return Expressions.call(
                BuiltInMethod.PARSE_ARRAY_FROM_TEXT.method,
                Expressions.call( resultSet_, "getString", Expressions.constant( i + 1 ) )
        );

    }


    private static Expression getOfPolyExpression( AlgDataType fieldType, Expression source, ParameterExpression resultSet_, int i, SqlDialect dialect ) {
        final Expression poly;
        String methodName = fieldType.isNullable() ? "ofNullable" : "of";
        switch ( fieldType.getPolyType() ) {
            case BIGINT:
                poly = Expressions.call( PolyLong.class, methodName, Expressions.convert_( source, Number.class ) );
                break;
            case VARCHAR:
            case CHAR:
                poly = Expressions.call( PolyString.class, methodName, Expressions.convert_( source, String.class ) );
                break;
            case SMALLINT:
            case TINYINT:
            case INTEGER:
                poly = Expressions.call( PolyInteger.class, methodName, Expressions.convert_( source, Number.class ) );
                break;
            case BOOLEAN:
                poly = Expressions.call( PolyBoolean.class, methodName, Expressions.convert_( source, Boolean.class ) );
                break;
            case FLOAT:
            case REAL:
                poly = Expressions.call( PolyFloat.class, methodName, Expressions.convert_( source, Number.class ) );
                break;
            case DOUBLE:
                poly = Expressions.call( PolyDouble.class, methodName, Expressions.convert_( source, Number.class ) );
                break;
            case TIME:
                poly = Expressions.call( PolyTime.class, methodName, Expressions.convert_( source, Time.class ) );
                break;
            case TIMESTAMP:
                UnaryExpression timestamp = Expressions.convert_( source, Timestamp.class );
                poly = Expressions.call( PolyTimestamp.class, methodName, timestamp );
                break;
            case DATE:
                Expression date = Expressions.convert_( source, Date.class );
                poly = Expressions.call( PolyDate.class, methodName, date );
                break;
            case DECIMAL:
                poly = Expressions.call( PolyBigDecimal.class, methodName, Expressions.convert_( source, Number.class ), Expressions.constant( fieldType.getPrecision() ), Expressions.constant( fieldType.getScale() ) );
                break;
            case ARRAY:
                poly = Expressions.call( PolyList.class, methodName, source );
                break;
            case VARBINARY:
                if ( dialect.supportsComplexBinary() ) {
                    poly = Expressions.call( PolyBinary.class, methodName, Expressions.convert_( source, byte[].class ) );
                } else {
                    poly = dialect.handleRetrieval( fieldType, source, resultSet_, i + 1 );
                }
                break;
            case TEXT:
                poly = dialect.handleRetrieval( fieldType, source, resultSet_, i + 1 );
                break;
            case FILE:
            case AUDIO:
            case IMAGE:
            case VIDEO:
                poly = dialect.handleRetrieval( fieldType, source, resultSet_, i + 1 );
                break;
            case GEOMETRY:
                poly = dialect.handleRetrieval( fieldType, source, resultSet_, i + 1 );
                break;
            default:
                log.warn( "potentially unhandled polyValue" );
                poly = source;
        }
        return poly;
    }


    @Override
    public AlgNode copy( AlgTraitSet traitSet, List<AlgNode> inputs ) {
        return new JdbcToEnumerableConverter( getCluster(), traitSet, AbstractAlgNode.sole( inputs ), insertTargetFields, nativeTemporalFields );
    }


    @Override
    public AlgOptCost computeSelfCost( AlgPlanner planner, AlgMetadataQuery mq ) {
        return super.computeSelfCost( planner, mq ).multiplyBy( .1 );
    }


    @Override
    public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
        // Generate:
        //   ResultSetEnumerable.of(schema.getDataSource(), "select ...")
        final BlockBuilder builder0 = new BlockBuilder( false );
        final JdbcAlg child = (JdbcAlg) getInput();
        final PhysType physType =
                PhysTypeImpl.of(
                        implementor.getTypeFactory(),
                        getTupleType(),
                        pref.prefer( JavaTupleFormat.CUSTOM ) );
        final JdbcConvention jdbcConvention = (JdbcConvention) child.getConvention();
        SqlString sqlString = generateSql( jdbcConvention.dialect, jdbcConvention.getJdbcSchema() );
        String sql = sqlString.getSql();
        if ( RuntimeConfig.DEBUG.getBoolean() ) {
            System.out.println( "[" + sql + "]" );
        }
        Hook.QUERY_PLAN.run( sql );
        final Expression sql_ = builder0.append( "sql", Expressions.constant( sql ) );
        final int fieldCount = getTupleType().getFieldCount();
        BlockBuilder builder = new BlockBuilder();
        final ParameterExpression resultSet_ = Expressions.parameter( Modifier.FINAL, ResultSet.class, builder.newName( "resultSet" ) );
        final CalendarPolicy calendarPolicy = jdbcConvention.dialect.getCalendarPolicy();
        final Expression calendar_;

        if ( Objects.requireNonNull( calendarPolicy ) == CalendarPolicy.LOCAL ) {
            calendar_ =
                    builder0.append(
                            "calendar",
                            Expressions.call( Calendar.class, "getInstance", getTimeZoneExpression( implementor ) ) );
        } else {
            calendar_ = null;
        }

        final Expression values_ = builder.append(
                "values",
                Expressions.newArrayBounds( PolyValue.class, 1, Expressions.constant( fieldCount ) ) );
        for ( int i = 0; i < fieldCount; i++ ) {
            generateGet(
                    implementor,
                    physType,
                    builder,
                    resultSet_,
                    i,
                    Expressions.arrayIndex( values_, Expressions.constant( i ) ),
                    calendar_,
                    calendarPolicy,
                    jdbcConvention.dialect );
        }
        builder.add( Expressions.return_( null, values_ ) );
        //}
        final ParameterExpression e_ = Expressions.parameter( SQLException.class, builder.newName( "e" ) );
        final Expression rowBuilderFactory_ =
                builder0.append(
                        "rowBuilderFactory",
                        Expressions.lambda(
                                Expressions.block(
                                        Expressions.return_(
                                                null,
                                                Expressions.lambda(
                                                        Expressions.block(
                                                                Expressions.tryCatch(
                                                                        builder.toBlock(),
                                                                        Expressions.catch_( e_, Expressions.throw_( Expressions.new_( GenericRuntimeException.class, e_ ) ) ) ) ) ) ) ),
                                resultSet_ ) );

        final Expression enumerable;

        if ( sqlString.getDynamicParameters() != null && !sqlString.getDynamicParameters().isEmpty() ) {
            final Expression preparedStatementConsumer_ =
                    builder0.append(
                            "preparedStatementConsumer",
                            Expressions.call(
                                    CREATE_ENRICHER_METHOD,
                                    Expressions.newArrayInit( Integer.class, 1, toIndexesTableExpression( sqlString ) ),
                                    DataContext.ROOT ) );

            enumerable = builder0.append(
                    "enumerable" + System.nanoTime(),
                    Expressions.call(
                            RESULT_SET_ENUMERABLE_OF_PREPARED_METHOD,
                            Expressions.call(
                                    Schemas.unwrap( jdbcConvention.expression, JdbcSchema.class ),
                                    JDBC_SCHEMA_GET_CONNECTION_HANDLER_METHOD,
                                    DataContext.ROOT ),
                            sql_,
                            rowBuilderFactory_,
                            preparedStatementConsumer_ ) );
        } else {
            enumerable = builder0.append(
                    "enumerable" + System.nanoTime(),
                    Expressions.call(
                            RESULT_SET_ENUMERABLE_OF_METHOD,
                            Expressions.call(
                                    Schemas.unwrap( jdbcConvention.expression, JdbcSchema.class ),
                                    JDBC_SCHEMA_GET_CONNECTION_HANDLER_METHOD,
                                    DataContext.ROOT ),
                            sql_,
                            rowBuilderFactory_ ) );
        }
        builder0.add(
                Expressions.statement(
                        Expressions.call(
                                enumerable,
                                RESULT_SET_ENUMERABLE_SET_TIMEOUT_METHOD,
                                DataContext.ROOT ) ) );
        builder0.add( Expressions.return_( null, enumerable ) );
        return implementor.result( physType, builder0.toBlock() );
    }


    private List<ConstantExpression> toIndexesTableExpression( SqlString sqlString ) {
        return sqlString.getDynamicParameters().stream()
                .map( Expressions::constant )
                .toList();
    }


    private UnaryExpression getTimeZoneExpression( EnumerableAlgImplementor implementor ) {
        return Expressions.convert_(
                Expressions.call(
                        implementor.getRootExpression(),
                        "get",
                        Expressions.constant( "timeZone" ) ),
                TimeZone.class );
    }


    private void generateGet(
            EnumerableAlgImplementor implementor,
            PhysType physType,
            BlockBuilder builder,
            ParameterExpression resultSet_,
            int i,
            Expression target,
            Expression calendar_,
            CalendarPolicy calendarPolicy,
            SqlDialect dialect ) {
        final Primitive primitive = Primitive.ofBoxOr( PolyValue.ofPrimitive( physType.fieldClass( i ), rowType.getFields().get( i ).getType().getPolyType() ) );
        final AlgDataType fieldType = physType.getTupleType().getFields().get( i ).getType();

        PolyType polyType = fieldType.getPolyType();
        switch ( calendarPolicy ) {
            case LOCAL, SHIFT:
                break;
            case NULL:
                // We don't specify a calendar at all, so we don't add an argument and instead use the version of
                // the getXXX that doesn't take a Calendar
                break;
            case DIRECT:
                polyType = PolyType.ANY;
                break;
        }
        final Expression source = switch ( polyType ) {
            // TODO js(knn): Make sure this is more than just a hotfix.
            //  add nullability stuff as well
            case ARRAY -> getPreprocessArrayExpression( resultSet_, i, dialect, fieldType );
            case DATE -> Expressions.call( resultSet_, "getDate", Expressions.constant( i + 1 ), UTC_EXPRESSION );
            case TIME -> Expressions.call( JdbcToEnumerableConverter.class, "readTime", resultSet_, Expressions.constant( i + 1 ) );
            case TIMESTAMP -> Expressions.call( resultSet_, "getTimestamp", Expressions.constant( i + 1 ), UTC_EXPRESSION );
            case FILE, AUDIO, IMAGE, VIDEO -> Expressions.call( resultSet_, BuiltInMethod.RESULTSET_GETBYTES.method, Expressions.constant( i + 1 ) );
            default -> Expressions.call( resultSet_, jdbcGetMethod( primitive ), Expressions.constant( i + 1 ) );
        };
        final Expression poly = polyType == PolyType.TIME ? source : getOfPolyExpression( fieldType, source, resultSet_, i, dialect );

        //source is null if an expression was already added to the builder.
        if ( poly != null ) {
            builder.add( Expressions.statement( Expressions.assign( target, poly ) ) );
        }

        // [POLYPHENYDB-596] If primitive type columns contain null value, returns null object
        if ( primitive != null ) {
            builder.add(
                    Expressions.ifThen(
                            Expressions.call( resultSet_, "wasNull" ),
                            Expressions.statement( Expressions.assign( target, PolyDefaults.NULLS.get( PolyValue.classFrom( polyType ) ).asExpression() ) ) ) );
        }


    }


    public static @Nullable PolyTime readTime( ResultSet result, int index ) throws SQLException {
        // java.sql.Time conversion can discard the fraction even when the store kept it.
        String text = result.getString( index );
        if ( text == null ) {
            return null;
        }
        try {
            // HSQLDB can omit the leading zero on the hour.
            String normalizedText = text.length() > 1 && text.charAt( 1 ) == ':' ? "0" + text : text;
            return PolyTime.of( (int) (LocalTime.parse( normalizedText ).toNanoOfDay() / 1_000_000) );
        } catch ( DateTimeParseException e ) {
            if ( text.startsWith( "24:" ) ) {
                if ( text.matches( "24:00(?::00(?:\\.0+)?)?" ) ) {
                    return PolyTime.of( (int) DateTimeUtils.MILLIS_PER_DAY );
                }
                throw new SQLException( "The store returned a TIME outside the supported day.", "22008", e );
            }
            Time time = result.getTime( index, Calendar.getInstance( TemporalFunctions.LOCAL_TZ ) );
            return time == null ? null : PolyTime.of( time );
        }
    }


    /**
     * E,g, {@code jdbcGetMethod(int)} returns "getInt".
     */
    private String jdbcGetMethod( Primitive primitive ) {
        return primitive == null
                ? "getObject"
                : "get" + Functions.initcap( primitive.primitiveName );
    }


    public static SqlNode assignmentCastType( SqlDialect dialect, AlgDataType target, boolean nativePrecision ) {
        ParserPos pos = ParserPos.ZERO;
        return nativePrecision
                ? new SqlDataTypeSpec( new SqlIdentifier( target.getPolyType().getName(), pos ), -1, -1, null, null, pos )
                : dialect.getCastSpec( target );
    }


    /** Preserve fractional TIME when JDBC reads the result of a store-side assignment. */
    public static SqlNode assignmentResult( SqlDialect dialect, AlgDataType target, SqlNode column ) {
        if ( dialect.useTextForTime() && target.getPolyType() == PolyType.TIME ) {
            ParserPos pos = ParserPos.ZERO;
            SqlNode varchar = new SqlDataTypeSpec( new SqlIdentifier( "VARCHAR", pos ), 12, -1, null, null, pos );
            return (SqlNode) OperatorRegistry.get( OperatorName.CAST ).createCall( pos, column, varchar );
        }
        return column;
    }


    private SqlString generateSql( SqlDialect dialect, JdbcSchema jdbcSchema ) {
        final JdbcImplementor jdbcImplementor = new JdbcImplementor( dialect, new JavaTypeFactoryImpl(), jdbcSchema );
        if ( insertTargetFields.isEmpty() ) {
            AlgNode input = getInput();
            if ( dialect.useTextForTime() && input.getTupleType().getFields().stream().anyMatch( field -> field.getType().getPolyType() == PolyType.TIME ) ) {
                // Convert only the final projection; filters, joins and sorts still operate on the native TIME column.
                RexBuilder builder = getCluster().getRexBuilder();
                AlgDataType varchar = getCluster().getTypeFactory().createPolyType( PolyType.VARCHAR, 12 );
                List<RexNode> projected = new ArrayList<>();
                for ( AlgDataTypeField field : input.getTupleType().getFields() ) {
                    RexNode column = builder.makeInputRef( input, field.getIndex() );
                    projected.add( field.getType().getPolyType() == PolyType.TIME ? builder.makeCast( varchar, column ) : column );
                }
                input = JdbcProject.create( input, projected, input.getTupleType().getFieldNames() );
            }
            return jdbcImplementor.visitChild( 0, input ).asStatement().toSqlString( dialect );
        }
        final JdbcImplementor.Result result = jdbcImplementor.visitChild( 0, getInput() );

        // Keep the complete source query below the assignment casts. In particular,
        // the store must resolve the common type of a UNION before the destination cast.
        ParserPos pos = ParserPos.ZERO;
        List<SqlNode> aliasOperands = new ArrayList<>();
        aliasOperands.add( result.asQueryOrValues() );
        aliasOperands.add( new SqlIdentifier( "insert_source", pos ) );
        List<SqlNode> columns = new ArrayList<>();
        for ( int i = 0; i < getInput().getTupleType().getFieldCount(); i++ ) {
            SqlIdentifier column = new SqlIdentifier( "insert_value_" + i, pos );
            aliasOperands.add( column );
            if ( i < insertTargetFields.size() ) {
                AlgDataTypeField target = insertTargetFields.get( i );
                if ( DataStore.isInsertSourceAssignmentType( target.getType().getPolyType() ) ) {
                    SqlNode castType = assignmentCastType( dialect, target.getType(), nativeTemporalFields.contains( target.getId() ) );
                    SqlNode cast = (SqlNode) OperatorRegistry.get( OperatorName.CAST ).createCall( pos, column, castType );
                    columns.add( assignmentResult( dialect, target.getType(), cast ) );
                    continue;
                }
            }
            columns.add( column );
        }
        SqlNode aliased = (SqlNode) OperatorRegistry.get( OperatorName.AS ).createCall( new SqlNodeList( aliasOperands, pos ) );
        SqlSelect select = new SqlSelect( pos, SqlNodeList.EMPTY, new SqlNodeList( columns, pos ), aliased, null, null, null, null, null, null, null );
        return select.toSqlString( dialect );
    }

}
