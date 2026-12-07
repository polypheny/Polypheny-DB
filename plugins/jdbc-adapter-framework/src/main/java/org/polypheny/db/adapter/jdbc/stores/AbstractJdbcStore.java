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

package org.polypheny.db.adapter.jdbc.stores;


import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import lombok.experimental.Delegate;
import lombok.extern.slf4j.Slf4j;
import org.pf4j.ExtensionPoint;
import org.polypheny.db.adapter.DataContext.ParameterValue;
import org.polypheny.db.adapter.DataStore;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.adapter.FragmentReadCosts;
import org.polypheny.db.adapter.RelationalModifyDelegate;
import org.polypheny.db.adapter.jdbc.JdbcImplementor;
import org.polypheny.db.adapter.jdbc.JdbcRules.JdbcProjectRule;
import org.polypheny.db.adapter.jdbc.JdbcSchema;
import org.polypheny.db.adapter.jdbc.JdbcTable;
import org.polypheny.db.adapter.jdbc.JdbcToEnumerableConverter;
import org.polypheny.db.adapter.jdbc.JdbcUtils;
import org.polypheny.db.adapter.jdbc.ResultSetEnumerable;
import org.polypheny.db.adapter.jdbc.connection.ConnectionFactory;
import org.polypheny.db.adapter.jdbc.connection.ConnectionHandler;
import org.polypheny.db.adapter.jdbc.connection.ConnectionHandlerException;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.InsertSourceOrdinals;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.allocation.AllocationCollection;
import org.polypheny.db.catalog.entity.allocation.AllocationGraph;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.allocation.AllocationTableWrapper;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalTableWrapper;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.prepare.Context;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexDynamicParam;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexShuttle;
import org.polypheny.db.runtime.PolyphenyDbException;
import org.polypheny.db.schema.Namespace;
import org.polypheny.db.sql.language.SqlDbFeature;
import org.polypheny.db.sql.language.SqlDialect;
import org.polypheny.db.sql.language.SqlIdentifier;
import org.polypheny.db.sql.language.SqlLiteral;
import org.polypheny.db.sql.language.SqlNode;
import org.polypheny.db.sql.language.SqlNodeList;
import org.polypheny.db.sql.language.SqlSelect;
import org.polypheny.db.sql.language.util.SqlString;
import org.polypheny.db.transaction.PolyXid;
import org.polypheny.db.transaction.QueryExecutionScope;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.VectorType;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyFloat;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.type.entity.temporal.PolyTimestamp;


@Slf4j
public abstract class AbstractJdbcStore extends DataStore<RelAdapterCatalog> implements ExtensionPoint {

    @Delegate(excludes = Exclude.class)
    private final RelationalModifyDelegate delegate;

    protected SqlDialect dialect;
    protected JdbcSchema currentJdbcSchema;

    protected ConnectionFactory connectionFactory;

    protected int dockerInstanceId;


    private static Map<String, String> validateFragmentCosts( Map<String, String> settings ) {
        FragmentReadCosts.fromSettings( settings );
        return settings;
    }


    @Override
    public void updateSettings( Map<String, String> newSettings ) {
        super.updateSettings( validateFragmentCosts( newSettings ) );
    }


    public AbstractJdbcStore(
            final long storeId,
            final String uniqueName,
            final Map<String, String> settings,
            final DeployMode mode,
            final SqlDialect dialect,
            final boolean persistent ) {
        super( storeId, uniqueName, validateFragmentCosts( settings ), mode, persistent, new RelAdapterCatalog( storeId ) );
        this.dialect = dialect;

        if ( deployMode == DeployMode.DOCKER ) {
            dockerInstanceId = Integer.parseInt( settings.get( "instanceId" ) );
            connectionFactory = deployDocker( dockerInstanceId );
        } else if ( deployMode == DeployMode.EMBEDDED ) {
            connectionFactory = deployEmbedded();
        } else if ( deployMode == DeployMode.REMOTE ) {
            connectionFactory = deployRemote();
        } else {
            throw new GenericRuntimeException( "Unknown deploy mode: " + deployMode.name() );
        }

        // Register the JDBC Pool Size as information in the information manager and enable it
        registerJdbcInformation();
        registerFeatures();
        // Create udfs
        createUdfs();
        this.delegate = new RelationalModifyDelegate( this, adapterCatalog );
    }


    protected ConnectionFactory deployDocker( int dockerInstanceId ) {
        throw new UnsupportedOperationException();
    }


    protected ConnectionFactory deployEmbedded() {
        throw new UnsupportedOperationException();
    }


    protected ConnectionFactory deployRemote() {
        throw new UnsupportedOperationException();
    }


    protected void registerJdbcInformation() {
        JdbcUtils.addInformationPoolSize( informationPage, informationGroups, informationElements, connectionFactory, getUniqueName() );
        addInformationPhysicalNames();
        enableInformationPage();
    }


    @Override
    public void updateNamespace( String name, long id ) {
        if ( adapterCatalog.getNamespace( id ) instanceof JdbcSchema schema ) {
            currentJdbcSchema = schema;
        } else {
            currentJdbcSchema = JdbcSchema.create( id, getDefaultPhysicalSchemaName(), connectionFactory, dialect, this );
            adapterCatalog.addNamespace( id, currentJdbcSchema );
        }
        putNamespace( currentJdbcSchema );
    }


    public void createUdfs() {

    }


    public void registerFeatures() {

    }


    @Override
    public Namespace getCurrentNamespace() {
        return currentJdbcSchema;
    }


    protected abstract String getTypeString( PolyType polyType );


    @Override
    public List<PhysicalEntity> createTable( Context context, LogicalTableWrapper logical, AllocationTableWrapper allocationWrapper ) {
        AllocationTable allocation = allocationWrapper.table;
        String namespaceName = getDefaultPhysicalSchemaName();
        String tableName = getPhysicalTableName( allocation.id );

        updateNamespace( logical.table.getNamespaceName(), logical.table.namespaceId );

        PhysicalTable table = adapterCatalog.createTable(
                namespaceName,
                tableName,
                allocationWrapper.columns.stream().collect( Collectors.toMap( c -> c.columnId, c -> getPhysicalColumnName( c.columnId ) ) ),
                logical.table,
                logical.columns.stream().collect( Collectors.toMap( c -> c.id, c -> c ) ),
                logical.pkIds, allocationWrapper );

        executeCreateTable( context, table, logical.pkIds );

        JdbcTable physical = this.currentJdbcSchema.createJdbcTable( table );
        adapterCatalog.replacePhysical( physical );
        return List.of( physical );
    }


    public void executeCreateTable( Context context, PhysicalTable table, List<Long> pkIds ) {
        if ( log.isDebugEnabled() ) {
            log.debug( "[{}] createTable: Qualified names: {}, physicalTableName: {}", getUniqueName(), table.namespaceName, table.name );
        }
        StringBuilder query = buildCreateTableQuery( table, pkIds );
        if ( RuntimeConfig.DEBUG.getBoolean() ) {
            log.info( "{} on store {}", query.toString(), this.getUniqueName() );
        }
        executeUpdate( query, context );
    }


    protected StringBuilder buildCreateTableQuery( PhysicalTable table, List<Long> pkIds ) {
        StringBuilder builder = new StringBuilder();
        builder.append( "CREATE TABLE " )
                .append( dialect.quoteIdentifier( table.namespaceName ) )
                .append( "." )
                .append( dialect.quoteIdentifier( table.name ) )
                .append( " ( " );
        boolean first = true;
        List<String> pkNames = new ArrayList<>();
        for ( PhysicalColumn column : table.columns ) {
            if ( !first ) {
                builder.append( ", " );
            }
            first = false;
            String name = dialect.quoteIdentifier( column.name );
            if ( pkIds.contains( column.id ) ) {
                pkNames.add( name );
            }

            builder.append( name ).append( " " );
            createColumnDefinition( column, builder );
            builder.append( " NULL" );
        }

        attachPrimaryKey( pkNames, builder );
        builder.append( " )" );
        return builder;
    }


    public void attachPrimaryKey( List<String> pkNames, StringBuilder builder ) {
        // empty on purpose
    }


    @Override
    public void addColumn( Context context, long allocId, LogicalColumn logicalColumn ) {
        String physicalColumnName = getPhysicalColumnName( logicalColumn.id );
        PhysicalTable table = adapterCatalog.fromAllocation( allocId );
        int max = adapterCatalog.getColumns( allocId ).stream().max( Comparator.comparingInt( a -> a.position ) ).orElseThrow().position;
        PhysicalColumn column = adapterCatalog.addColumn( physicalColumnName, allocId, max + 1, logicalColumn );

        StringBuilder query = buildAddColumnQuery( table, column );
        executeUpdate( query, context );
        // Insert default value
        if ( column.defaultValue != null ) {
            query = buildInsertDefaultValueQuery( table, column );
            executeUpdate( query, context );
        }

        updateNativePhysical( allocId );

    }


    protected StringBuilder buildAddColumnQuery( PhysicalTable table, PhysicalColumn column ) {
        StringBuilder builder = new StringBuilder();
        builder.append( "ALTER TABLE " )
                .append( dialect.quoteIdentifier( table.namespaceName ) )
                .append( "." )
                .append( dialect.quoteIdentifier( table.name ) );
        builder.append( " ADD " ).append( dialect.quoteIdentifier( column.name ) ).append( " " );
        createColumnDefinition( column, builder );
        builder.append( " NULL" );
        return builder;
    }


    protected String getColumnDefinitionString( PhysicalColumn column ) {
        StringBuilder builder = new StringBuilder();
        boolean supportsThisArray = column.collectionsType == PolyType.ARRAY && column.dimension != null && this.dialect.supportsArrays() && (this.dialect.supportsNestedArrays() || column.dimension == 1);
        AlgDataType algType = column.getAlgDataType( AlgDataTypeFactory.DEFAULT );
        if ( algType instanceof VectorType vectorType && dialect.vectorPushdownTypeIsPresent( vectorType.getVectorElementType() ) ) {
            builder.append( dialect.getTypeString( vectorType.getVectorElementType() ) )
                    .append( "(" )
                    .append( column.cardinality != null && column.cardinality > 0 ? column.cardinality : "" )
                    .append( ")" );
        } else if ( supportsThisArray ) {
            // Returns e.g. TEXT if arrays are not supported
            builder.append( getTypeString( column.type ) ).append( " " ).append( getTypeString( PolyType.ARRAY ).repeat( column.dimension ) );
        } else if ( column.collectionsType == PolyType.MAP ) {
            builder.append( getTypeString( PolyType.ARRAY ) );
        } else {
            PolyType type = column.dimension != null ? PolyType.TEXT : column.type; // nested array was not supported
            PolyType collectionsType = column.collectionsType == PolyType.ARRAY ? null : column.collectionsType; // nested array was not suppored

            builder.append( " " ).append( getTypeString( type ) );
            if ( doesTypeUseLength( type ) ) {
                if ( column.length == null && dialect.handleMissingLength( type ).isPresent() ) {
                    builder.append( dialect.handleMissingLength( type ).get() );
                } else if ( column.length != null ) {
                    builder.append( "(" ).append( column.length );
                    if ( column.scale != null ) {
                        builder.append( "," ).append( column.scale );
                    }
                    builder.append( ")" );
                }

            }
            if ( collectionsType != null ) {
                builder.append( " " ).append( getTypeString( column.collectionsType ) );
            }
        }
        return builder.toString().trim();
    }


    protected void createColumnDefinition( PhysicalColumn column, StringBuilder builder ) {
        builder.append( getColumnDefinitionString( column ) );
    }


    protected StringBuilder buildInsertDefaultValueQuery( PhysicalTable table, PhysicalColumn column ) {
        StringBuilder builder = new StringBuilder();
        builder.append( "UPDATE " )
                .append( dialect.quoteIdentifier( table.namespaceName ) )
                .append( "." )
                .append( dialect.quoteIdentifier( table.name ) );
        builder.append( " SET " ).append( dialect.quoteIdentifier( column.name ) ).append( " = " );

        if ( column.collectionsType == PolyType.ARRAY ) {
            throw new GenericRuntimeException( "Default values are not supported for array types" );
        }

        SqlLiteral literal = switch ( Objects.requireNonNull( column.defaultValue ).type ) {
            case BOOLEAN -> SqlLiteral.createBoolean( Boolean.parseBoolean( column.defaultValue.value.toJson() ), ParserPos.ZERO );
            case INTEGER, DECIMAL, BIGINT -> SqlLiteral.createExactNumeric( column.defaultValue.value.toJson(), ParserPos.ZERO );
            case REAL, DOUBLE -> SqlLiteral.createApproxNumeric( column.defaultValue.value.toJson(), ParserPos.ZERO );
            case VARCHAR -> SqlLiteral.createCharString( column.defaultValue.value.toJson(), ParserPos.ZERO );
            default -> throw new PolyphenyDbException( "Not yet supported default value type: " + column.defaultValue.type );
        };
        builder.append( literal.toSqlString( dialect ) );
        return builder;
    }


    // Make sure to update overridden methods as well
    @Override
    public void updateColumnType( Context context, long allocId, LogicalColumn newCol ) {
        PhysicalColumn column = adapterCatalog.updateColumnType( allocId, newCol );

        if ( !this.dialect.supportsNestedArrays() && column.collectionsType != null ) {
            return;
        }
        PhysicalTable physicalTable = adapterCatalog.fromAllocation( allocId );

        StringBuilder builder = new StringBuilder();
        builder.append( "ALTER TABLE " )
                .append( dialect.quoteIdentifier( physicalTable.namespaceName ) )
                .append( "." )
                .append( dialect.quoteIdentifier( physicalTable.name ) );
        builder.append( " ALTER COLUMN " ).append( dialect.quoteIdentifier( column.name ) );
        builder.append( " " ).append( getColumnDefinitionString( column ) );
        executeUpdate( builder, context );

        updateNativePhysical( allocId );

    }


    public boolean doesTypeUseLength( PolyType type ) {
        return type != PolyType.TEXT;
    }


    @Override
    public void dropTable( Context context, long allocId ) {
        PhysicalTable table = adapterCatalog.fromAllocation( allocId );
        StringBuilder builder = new StringBuilder();

        builder.append( "DROP TABLE " )
                .append( dialect.quoteIdentifier( table.namespaceName ) )
                .append( "." )
                .append( dialect.quoteIdentifier( table.name ) );

        if ( RuntimeConfig.DEBUG.getBoolean() ) {
            log.info( "{} from store {}", builder, this.getUniqueName() );
        }
        executeUpdate( builder, context );
        adapterCatalog.removeAllocAndPhysical( allocId );
    }


    @Override
    public void renameLogicalColumn( long id, String newColumnName ) {
        adapterCatalog.renameLogicalColumn( id, newColumnName );
        adapterCatalog.fields.values().stream().filter( c -> c.id == id ).forEach( c -> updateNativePhysical( c.allocId ) );
    }


    @Override
    public void dropColumn( Context context, long allocId, long columnId ) {
        PhysicalTable table = adapterCatalog.fromAllocation( allocId );
        PhysicalColumn column = adapterCatalog.getColumn( columnId, allocId );
        StringBuilder builder = new StringBuilder();
        builder.append( "ALTER TABLE " )
                .append( dialect.quoteIdentifier( table.namespaceName ) )
                .append( "." )
                .append( dialect.quoteIdentifier( table.name ) );
        builder.append( " DROP " ).append( dialect.quoteIdentifier( column.name ) );
        executeUpdate( builder, context );
        adapterCatalog.dropColumn( allocId, columnId );

        updateNativePhysical( allocId );
    }


    protected void updateNativePhysical( long allocId ) {
        PhysicalTable table = adapterCatalog.fromAllocation( allocId );
        adapterCatalog.replacePhysical( this.currentJdbcSchema.createJdbcTable( table ) );
    }


    @Override
    public void truncate( Context context, long allocId ) {
        PhysicalTable physical = adapterCatalog.fromAllocation( allocId );

        StringBuilder builder = new StringBuilder();
        builder.append( "TRUNCATE TABLE " )
                .append( dialect.quoteIdentifier( physical.namespaceName ) )
                .append( "." )
                .append( dialect.quoteIdentifier( physical.name ) );
        executeUpdate( builder, context );
    }


    protected void executeUpdate( StringBuilder builder, Context context ) {
        try {
            context.getStatement().getTransaction().registerInvolvedAdapter( this );
            connectionFactory.getOrCreateConnectionHandler( context.getStatement().getTransaction().getXid() ).executeUpdate( builder.toString() );
        } catch ( Exception e ) {
            throw new GenericRuntimeException( e );
        }
    }


    @Override
    public boolean supportsReadInsertSource() {
        return dialect.supportsAliasedValues();
    }


    @Override
    public Optional<AlgNode> readInsertSource( AlgNode physicalInsert, List<AlgDataTypeField> targetFields, Set<Long> nativeTemporalFields ) {
        return JdbcToEnumerableConverter.readInsertSource( adapterId, physicalInsert, targetFields, nativeTemporalFields );
    }


    @Override
    public Optional<InsertSourceOrdinals> markInsertSource( AlgNode source, int firstOrdinal, List<AlgDataTypeField> identityFields ) {
        return JdbcToEnumerableConverter.markInsertSource( source, firstOrdinal, identityFields );
    }


    @Override
    public List<PolyValue> castNumericAssignments( Transaction transaction, AlgCluster cluster, AlgDataType target, List<NumericAssignment> assignments ) {
        return castAssignments( transaction, cluster, target, dialect.getCastSpec( target ), assignments,
                (assignment, bindings) -> numericAssignmentSource( cluster, assignment, bindings ) );
    }


    @Override
    public List<PolyValue> castTemporalAssignments( Transaction transaction, AlgCluster cluster, AlgDataType target, boolean nativePrecision,
            List<TemporalAssignment> assignments ) {
        AlgDataType input = cluster.getTypeFactory().createPolyType( target.getPolyType(), PolyType.MAX_DATETIME_PRECISION );
        SqlNode castType = JdbcToEnumerableConverter.assignmentCastType( dialect, target, nativePrecision );
        return castAssignments( transaction, cluster, target, castType, assignments,
                (assignment, bindings) -> assignment.expression() == null
                        ? bindAssignment( input, assignment.value(), bindings )
                        : bindAssignmentExpression( assignment.expression(), assignment.parameters(), bindings ) );
    }


    private <T> List<PolyValue> castAssignments( Transaction transaction, AlgCluster cluster, AlgDataType target, SqlNode castType, List<T> assignments,
            BiFunction<T, List<ParameterValue>, RexNode> source ) {
        transaction.registerInvolvedAdapter( this );
        List<PolyValue> converted = new ArrayList<>( assignments.size() );
        final int batchSize = 128;
        try {
            ConnectionHandler handler = connectionFactory.getOrCreateConnectionHandler( transaction.getXid() );
            for ( int offset = 0; offset < assignments.size(); offset += batchSize ) {
                int count = Math.min( batchSize, assignments.size() - offset );
                List<RexNode> expressions = new ArrayList<>( count );
                List<ParameterValue> bindings = new ArrayList<>( count );
                List<String> names = new ArrayList<>( count );
                for ( int i = 0; i < count; i++ ) {
                    expressions.add( source.apply( assignments.get( offset + i ), bindings ) );
                    names.add( "bound_value_" + i );
                }
                LogicalRelProject sources = LogicalRelProject.create( LogicalRelValues.createOneRow( cluster ), expressions, names );
                JdbcImplementor implementor = new JdbcImplementor( dialect, transaction.getTypeFactory(), currentJdbcSchema );
                // As in INSERT ... SELECT, evaluate the source (including explicit casts)
                // before assigning to the destination type. Inlining the two casts can
                // let the store infer a bound parameter's type from the destination.
                SqlSelect destination = implementor.visitChild( 0, sources ).subSelect();
                List<SqlNode> castColumns = names.stream()
                        .map( name -> (SqlNode) OperatorRegistry.get( OperatorName.CAST ).createCall(
                                ParserPos.ZERO, new SqlIdentifier( name, ParserPos.ZERO ), castType ) )
                        .toList();
                destination.setSelectList( new SqlNodeList( castColumns, ParserPos.ZERO ) );
                SqlString sql = destination.toSqlString( dialect );
                try ( PreparedStatement select = handler.prepareStatement( sql.getSql() ) ) {
                    long remaining = QueryExecutionScope.remainingTimeoutMillis();
                    if ( remaining > 0 ) {
                        try {
                            select.setQueryTimeout( (int) Math.min( Integer.MAX_VALUE, 1 + (remaining - 1) / 1000 ) );
                        } catch ( SQLFeatureNotSupportedException e ) {
                            log.debug( "The adapter does not support a native assignment query timeout", e );
                        }
                    }
                    List<Integer> parameterOrder = sql.getDynamicParameters();
                    if ( parameterOrder != null ) {
                        for ( int i = 0; i < parameterOrder.size(); i++ ) {
                            ParameterValue parameter = bindings.get( parameterOrder.get( i ) );
                            ResultSetEnumerable.setDynamicParam( select, i + 1, parameter.value(), parameter.type(), handler );
                        }
                    }
                    try ( ResultSet row = select.executeQuery() ) {
                        if ( !row.next() ) {
                            throw new GenericRuntimeException( "The native assignment cast returned no row." );
                        }
                        for ( int i = 1; i <= count; i++ ) {
                            PolyValue value = switch ( target.getPolyType() ) {
                                case TINYINT, SMALLINT, INTEGER -> PolyInteger.of( row.getInt( i ) );
                                case BIGINT -> PolyLong.of( row.getLong( i ) );
                                case DECIMAL -> PolyBigDecimal.of( row.getBigDecimal( i ) );
                                case REAL, FLOAT -> PolyFloat.of( row.getFloat( i ) );
                                case DOUBLE -> PolyDouble.of( row.getDouble( i ) );
                                case TIME -> JdbcToEnumerableConverter.readTime( row, i );
                                case TIMESTAMP -> {
                                    Timestamp timestamp = row.getTimestamp( i, Calendar.getInstance( TimeZone.getTimeZone( "UTC" ) ) );
                                    yield timestamp == null ? PolyNull.NULL : PolyTimestamp.of( timestamp );
                                }
                                default -> throw new IllegalArgumentException( "Unsupported assignment target " + target );
                            };
                            converted.add( row.wasNull() ? PolyNull.NULL : value );
                        }
                    }
                }
            }
            return converted;
        } catch ( SQLException e ) {
            throw new PolyphenyDbException( target.getPolyType() + " assignment failed: " + e.getMessage(), e, e.getSQLState() );
        } catch ( ConnectionHandlerException e ) {
            throw new GenericRuntimeException( e );
        }
    }


    private RexNode numericAssignmentSource( AlgCluster cluster, NumericAssignment assignment, List<ParameterValue> bindings ) {
        NumericExpression expression = assignment.expression();
        if ( expression != null && (!(expression.node() instanceof RexCall) || JdbcProjectRule.supports( currentJdbcSchema.getConvention(),
                LogicalRelProject.create( LogicalRelValues.createOneRow( cluster ), List.of( expression.node() ), List.of( "assignment" ) ) )) ) {
            return bindAssignmentExpression( expression.node(), expression.parameters(), bindings );
        }
        return bindAssignment( assignment.inputType(), assignment.value(), bindings );
    }


    private static RexNode bindAssignmentExpression( RexNode expression, Map<Long, PolyValue> parameters, List<ParameterValue> bindings ) {
        return expression.accept( new RexShuttle() {
            @Override
            public RexNode visitDynamicParam( RexDynamicParam parameter ) {
                return bindAssignment( parameter.getType(), parameters.get( parameter.getIndex() ), bindings );
            }
        } );
    }


    private static RexNode bindAssignment( AlgDataType input, PolyValue value, List<ParameterValue> bindings ) {
        int index = bindings.size();
        bindings.add( new ParameterValue( index, input, value ) );
        return new RexDynamicParam( input, index );
    }


    @Override
    public void restoreTable( AllocationTable alloc, List<PhysicalEntity> entities, Context context ) {
        for ( PhysicalEntity entity : entities ) {
            PhysicalTable table = entity.unwrapOrThrow( PhysicalTable.class );
            if ( !isPersistent() ) {
                executeCreateTable( context, table, table.uniqueFieldIds );
            }

            updateNamespace( table.namespaceName, table.namespaceId );
            adapterCatalog.addPhysical( alloc, currentJdbcSchema.createJdbcTable( table.unwrapOrThrow( PhysicalTable.class ) ) );
        }
    }


    @Override
    public void restoreGraph( AllocationGraph alloc, List<PhysicalEntity> entities, Context context ) {
        // already created substitution with the restore tables
        // restore link between alloc and physical
        adapterCatalog.addPhysical( alloc, entities.toArray( new PhysicalEntity[]{} ) );
    }


    @Override
    public void restoreCollection( AllocationCollection alloc, List<PhysicalEntity> entities, Context context ) {
        // already created substitution with the restore tables
        // restore link between alloc and physical
        adapterCatalog.addPhysical( alloc, entities.toArray( new PhysicalEntity[]{} ) );
    }


    @Override
    public boolean prepare( PolyXid xid ) {
        if ( connectionFactory.hasConnectionHandler( xid ) ) {
            try {
                return connectionFactory.getConnectionHandler( xid ).prepare();
            } catch ( ConnectionHandlerException e ) {
                throw new GenericRuntimeException( e );
            }
        } else {
            log.warn( "There is no connection to prepare (Uniquename: {}, XID: {})! Returning true.", getUniqueName(), xid );
            return true;
        }
    }


    @Override
    public void commit( PolyXid xid ) {
        if ( connectionFactory.hasConnectionHandler( xid ) ) {
            try {
                connectionFactory.getConnectionHandler( xid ).commit();
            } catch ( Throwable e ) {
                throw new GenericRuntimeException( e );
            }
        } else {
            log.warn( "There is no connection to commit (Uniquename: {}, XID: {})!", getUniqueName(), xid );
        }
    }


    @Override
    public void rollback( PolyXid xid ) {
        if ( connectionFactory.hasConnectionHandler( xid ) ) {
            try {
                connectionFactory.getConnectionHandler( xid ).rollback();
            } catch ( ConnectionHandlerException e ) {
                throw new GenericRuntimeException( e );
            }
        } else {
            log.warn( "There is no connection to rollback (Uniquename: {}, XID: {})!", getUniqueName(), xid );
        }
    }


    @Override
    public void shutdown() {
        try {
            removeInformationPage();
            connectionFactory.close();
        } catch ( SQLException e ) {
            log.warn( "Exception while shutting down {}", getUniqueName(), e );
        }
    }


    public String getPhysicalTableName( long tableId ) {
        return "tab" + tableId;
    }


    public String getPhysicalColumnName( long columnId ) {
        return "col" + columnId;
    }


    protected String getPhysicalIndexName( long physicalId, long indexId ) {
        return "idx" + physicalId + "_" + indexId;
    }


    public abstract String getDefaultPhysicalSchemaName();


    @Override
    public List<String> getActiveFeatureNames() {
        return dialect.getSupportedFeatures().stream()
                .map( SqlDbFeature::displayName )
                .toList();
    }


    @SuppressWarnings("unused")
    public interface Exclude {

        void dropColumn( Context context, long allocId, long columnId );

        void dropTable( Context context, long allocId );

        void updateColumnType( Context context, long allocId, LogicalColumn newCol );

        void addColumn( Context context, long allocId, LogicalColumn logicalColumn );

        void refreshTable( long allocId );

        void createTable( Context context, LogicalTableWrapper logical, AllocationTableWrapper allocationWrapper );

        void restoreTable( AllocationTable alloc, List<PhysicalEntity> entities );

        void restoreGraph( AllocationGraph alloc, List<PhysicalEntity> entities, Context context );

        void restoreCollection( AllocationCollection alloc, List<PhysicalEntity> entities, Context context );

        void renameLogicalColumn( long id, String newName );

    }

}
