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

package org.polypheny.db.adapter.jdbc.sources;


import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import lombok.experimental.Delegate;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.dbcp2.BasicDataSource;
import org.pf4j.ExtensionPoint;
import org.polypheny.db.adapter.DataSource;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.adapter.RelationalDataSource;
import org.polypheny.db.adapter.RelationalScanDelegate;
import org.polypheny.db.adapter.jdbc.JdbcSchema;
import org.polypheny.db.adapter.jdbc.JdbcTable;
import org.polypheny.db.adapter.jdbc.JdbcUtils;
import org.polypheny.db.adapter.jdbc.connection.ConnectionFactory;
import org.polypheny.db.adapter.jdbc.connection.ConnectionHandler;
import org.polypheny.db.adapter.jdbc.connection.ConnectionHandlerException;
import org.polypheny.db.adapter.jdbc.connection.TransactionalConnectionFactory;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.allocation.AllocationTableWrapper;
import org.polypheny.db.catalog.entity.logical.LogicalTableWrapper;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.ForeignKeyOption;
import org.polypheny.db.plugins.PolyPluginManager;
import org.polypheny.db.prepare.Context;
import org.polypheny.db.schema.Namespace;
import org.polypheny.db.sql.language.SqlDbFeature;
import org.polypheny.db.sql.language.SqlDialect;
import org.polypheny.db.transaction.PUID;
import org.polypheny.db.transaction.PolyXid;
import org.polypheny.db.type.PolyType;


@Slf4j
public abstract class AbstractJdbcSource extends DataSource<RelAdapterCatalog> implements RelationalDataSource, ExtensionPoint {

    @Delegate(excludes = Exclude.class)
    private final RelationalScanDelegate delegate;

    protected SqlDialect dialect;
    protected JdbcSchema currentJdbcSchema;

    protected ConnectionFactory connectionFactory;


    public AbstractJdbcSource(
            final long storeId,
            final String uniqueName,
            final Map<String, String> settings,
            final DeployMode mode,
            final String diverClass,
            final SqlDialect dialect,
            final boolean readOnly ) {
        super( storeId, uniqueName, settings, mode, readOnly, new RelAdapterCatalog( storeId ), Set.of( DataModel.RELATIONAL ) );
        this.connectionFactory = createConnectionFactory( settings, dialect, diverClass );
        this.dialect = dialect;
        // Register the JDBC Pool Size as information in the information manager and enable it
        registerInformationPage();

        this.delegate = new RelationalScanDelegate( this, adapterCatalog );
    }


    protected void registerInformationPage() {
        JdbcUtils.addInformationPoolSize( informationPage, informationGroups, informationElements, connectionFactory, getUniqueName() );
        addInformationPhysicalNames();
        enableInformationPage();
    }


    protected ConnectionFactory createConnectionFactory( final Map<String, String> settings, SqlDialect dialect, String driverClass ) {
        BasicDataSource dataSource = new BasicDataSource();
        dataSource.setDriverClassName( driverClass );

        final String connectionUrl = getConnectionUrl( settings.get( "host" ), Integer.parseInt( settings.get( "port" ) ), settings.get( "database" ) );
        dataSource.setUrl( connectionUrl );
        if ( log.isDebugEnabled() ) {
            log.debug( "JDBC Connection URL: {}", connectionUrl );
        }
        dataSource.setUsername( settings.get( "username" ) );
        dataSource.setPassword( settings.get( "password" ) );
        dataSource.setDriverClassLoader( PolyPluginManager.getMainClassLoader() );
        switch ( settings.get( "transactionIsolation" ) ) {
            case "SERIALIZABLE":
                dataSource.setDefaultTransactionIsolation( Connection.TRANSACTION_SERIALIZABLE );
                break;
            case "READ_UNCOMMITTED":
                dataSource.setDefaultTransactionIsolation( Connection.TRANSACTION_READ_UNCOMMITTED );
                break;
            case "READ_COMMITTED":
                dataSource.setDefaultTransactionIsolation( Connection.TRANSACTION_READ_COMMITTED );
                break;
            case "REPEATABLE_READ":
                dataSource.setDefaultTransactionIsolation( Connection.TRANSACTION_REPEATABLE_READ );
                break;
        }
        return new TransactionalConnectionFactory( dataSource, Integer.parseInt( settings.get( "maxConnections" ) ), dialect );
    }


    @Override
    public void updateNamespace( String name, long id ) {
        if ( getNamespace( id ) instanceof JdbcSchema schema ) {
            currentJdbcSchema = schema;
        } else {
            currentJdbcSchema = JdbcSchema.create( id, name, connectionFactory, dialect, this );
        }
        putNamespace( currentJdbcSchema );
    }


    @Override
    public Namespace getCurrentNamespace() {
        return currentJdbcSchema;
    }


    protected abstract String getConnectionUrl( final String dbHostname, final int dbPort, final String dbName );


    @Override
    public void truncate( Context context, long allocId ) {
        PhysicalTable table = adapterCatalog.getTable( allocId );
        StringBuilder builder = new StringBuilder();
        builder.append( "TRUNCATE TABLE " )
                .append( dialect.quoteIdentifier( table.namespaceName ) )
                .append( "." )
                .append( dialect.quoteIdentifier( table.name ) );
        executeUpdate( builder, context );
    }


    protected void executeUpdate( StringBuilder builder, Context context ) {
        try {
            context.getStatement().getTransaction().registerInvolvedAdapter( this );
            connectionFactory.getOrCreateConnectionHandler( context.getStatement().getTransaction().getXid() ).executeUpdate( builder.toString() );
        } catch ( SQLException | ConnectionHandlerException e ) {
            throw new GenericRuntimeException( e );
        }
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
            log.warn( "There is no connection to prepare (Unique name: {}, XID: {})! Returning true.", getUniqueName(), xid );
            return true;
        }
    }


    @Override
    public void commit( PolyXid xid ) {
        if ( connectionFactory.hasConnectionHandler( xid ) ) {
            try {
                connectionFactory.getConnectionHandler( xid ).commit();
            } catch ( ConnectionHandlerException e ) {
                throw new GenericRuntimeException( e );
            }
        } else {
            log.warn( "There is no connection to commit (Unique name: {}, XID: {})!", getUniqueName(), xid );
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
            log.warn( "There is no connection to rollback (Unique name: {}, XID: {})!", getUniqueName(), xid );
        }
    }


    protected abstract boolean requiresSchema();


    /**
     * Reads the exported columns of all source tables.
     * <p>
     * The method obtains a connection from the connection factory, resolves the set of tables that should be inspected,
     * and reads the metadata for each table individually.
     *
     * @return mapping from table name to its exported columns
     * @throws GenericRuntimeException if metadata can't be read
     */
    @Override
    public Map<String, List<ExportedColumn>> getExportedColumns() {
        PolyXid xid = PolyXid.generateLocalTransactionIdentifier( PUID.EMPTY_PUID, PUID.EMPTY_PUID );
        try {
            ConnectionHandler connectionHandler = connectionFactory.getOrCreateConnectionHandler( xid );
            java.sql.Statement statement = connectionHandler.getStatement();
            Connection connection = statement.getConnection();
            return readExportedColumns( connection );
        } catch ( SQLException | ConnectionHandlerException e ) {
            throw new GenericRuntimeException( "Exception while collecting schema information!", e );
        }
    }


    @Override
    public Map<String, List<ExportedColumn>> getExportedColumnsFresh() {
        try ( Connection connection = connectionFactory.getFreshConnection() ) {
            return readExportedColumns( connection );
        } catch ( SQLException e ) {
            throw new GenericRuntimeException( "Exception while collecting fresh schema information!", e );
        }
    }


    /**
     * Reads the exported columns of one specific source table using a fresh connection.
     * <p>
     * This method is used for targeted schema refreshes, where only the currently opened table should be inspected instead
     * of scanning the whole source.
     *
     * @param schema the schema name of the source table or {@code null} if the source doesn't use schemas
     * @param table the physical table name
     * @return the exported columns of the specified table
     * @throws GenericRuntimeException if metadata can't be read
     */
    @Override
    public List<ExportedColumn> getExportedColumnsForTable( String schema, String table ) {
        try ( Connection connection = connectionFactory.getFreshConnection() ) {
            return readExportedColumnsForSingleTable( connection, schema, table );
        } catch ( SQLException e ) {
            throw new GenericRuntimeException( "Exception while collecting fresh schema information for table!", e );
        }
    }


    @Override
    public List<ExportedForeignKey> getExportedForeignKeysForTable( String schema, String table ) {
        try ( Connection connection = connectionFactory.getFreshConnection() ) {
            return readExportedForeignKeysForSingleTable( connection, schema, table );
        } catch ( SQLException e ) {
            throw new GenericRuntimeException( "Exception while collecting fresh foreign key schema information for table!", e );
        }
    }


    /**
     * Reads the exported columns for all relevant source tables using the provided connection.
     * <p>
     * The list of tables is determined by {@link #resolveTableNames(Connection)}.
     * For each resolved table, the actual metadata extraction is delegated to
     * {@link #readExportedColumnsForSingleTable(Connection, String, String)}.
     *
     * @param connection the connection used to read metadata
     * @return mapping from table name to its exported columns
     * @throws SQLException if metadata access fails
     */
    private Map<String, List<ExportedColumn>> readExportedColumns( Connection connection ) throws SQLException {
        Map<String, List<ExportedColumn>> map = new HashMap<>();

        for ( String str : resolveTableNames( connection ) ) {
            str = str.trim();
            if ( str.isEmpty() ) {
                continue;
            }

            String[] names = str.split( "\\." );
            if ( names.length == 0 || names.length > 2 || (requiresSchema() && names.length == 1) ) {
                throw new GenericRuntimeException( "Invalid table name: " + str );
            }

            String schemaPattern;
            String tableName;
            if ( requiresSchema() ) {
                schemaPattern = names[0];
                tableName = names[1];
            } else {
                schemaPattern = null;
                tableName = names[0];
            }

            map.put( tableName, readExportedColumnsForSingleTable( connection, schemaPattern, tableName ) );
        }

        return map;
    }


    /**
     * Resolves the set of source tables whose metadata should be read.
     * <p>
     * If tables are explicitly specified in the adapter settings during deployment,
     * this list is used directly. Otherwise, the available tables are discovered
     * via JDBC metadata.
     *
     * @param connection the JDBC connection used for table discovery
     * @return list of table identifiers as strings, e.g. {@code public.customers}
     * @throws SQLException if JDBC metadata access fails
     */
    private List<String> resolveTableNames( Connection connection ) throws SQLException {
        String tablesSetting = settings.get( "tables" );

        // Use manually specified tables in adapter settings (if specified)
        if ( tablesSetting != null && !tablesSetting.trim().isEmpty() ) {
            List<String> configuredTables = new ArrayList<>();
            for ( String table : tablesSetting.split( "," ) ) {
                table = table.trim();
                if ( !table.isEmpty() ) {
                    configuredTables.add( table );
                }
            }
            return configuredTables;
        }

        // Discover tables automatic via JDBC metadata
        DatabaseMetaData dbmd = connection.getMetaData();

        String schemaPattern;
        if ( requiresSchema() ) {
            schemaPattern = "%";
        } else {
            schemaPattern = null;
        }

        String[] types = { "TABLE" };

        List<String> discoveredTables = new ArrayList<>();

        try ( ResultSet rs = dbmd.getTables(
                settings.get( "database" ),
                schemaPattern,
                "%",
                types ) ) {
            while ( rs.next() ) {
                String schema;
                if ( requiresSchema() ) {
                    schema = rs.getString( "TABLE_SCHEM" );
                } else {
                    schema = null;
                }

                String table = rs.getString( "TABLE_NAME" );

                if ( schema != null ) {
                    discoveredTables.add( schema + "." + table );
                } else {
                    discoveredTables.add( table );
                }
            }
        }

        return discoveredTables;
    }


    /**
     * Reads the exported columns of a single source table from JDBC metadata.
     *
     * @param connection the connection used to read metadata
     * @param schemaPattern the schema name or {@code null} if schemas are not required
     * @param tableName the physical table name
     * @return exported column metadata of the specified table
     * @throws SQLException if metadata access fails
     */
    private List<ExportedColumn> readExportedColumnsForSingleTable(
            Connection connection,
            String schemaPattern,
            String tableName ) throws SQLException {

        DatabaseMetaData dbmd = connection.getMetaData();

        List<String> primaryKeyColumns = new ArrayList<>();
        try ( ResultSet row = dbmd.getPrimaryKeys( settings.get( "database" ), schemaPattern, tableName ) ) {
            while ( row.next() ) {
                primaryKeyColumns.add( row.getString( "COLUMN_NAME" ) );
            }
        }

        List<ExportedColumn> list = new ArrayList<>();
        Map<String, CollectionMetadata> cardinalities = fetchColumnMetadata( connection, schemaPattern, tableName );
        try ( ResultSet row = dbmd.getColumns( settings.get( "database" ), schemaPattern, tableName, "%" ) ) {
            while ( row.next() ) {
                int jdbcDataType = row.getInt( "DATA_TYPE" );
                String typeName = row.getString( "TYPE_NAME" );
                PolyType type;
                PolyType collectionsType = null;
                Integer length = null, scale = null, dimension = null, cardinality = null;
                type = PolyType.getNameForJdbcType( jdbcDataType );
                if ( isNativeVectorType( typeName ) ) {
                    type = PolyType.OTHER;
                }
                switch ( type ) {
                    case BOOLEAN:
                    case TINYINT:
                    case SMALLINT:
                    case INTEGER:
                    case BIGINT:
                    case FLOAT:
                    case REAL:
                    case DOUBLE:
                    case DATE:
                        break;
                    case DECIMAL:
                        length = row.getInt( "COLUMN_SIZE" );
                        scale = row.getInt( "DECIMAL_DIGITS" );
                        break;
                    case TIME:
                        length = row.getInt( "DECIMAL_DIGITS" );
                        if ( length > 3 ) {
                            throw new GenericRuntimeException( "Unsupported precision for data type time: " + length );
                        }
                        break;
                    case TIMESTAMP:
                        length = row.getInt( "DECIMAL_DIGITS" );
                        if ( length > 3 ) {
                            throw new GenericRuntimeException( "Unsupported precision for data type timestamp: " + length );
                        }
                        break;
                    case CHAR:
                    case VARCHAR:
                        type = PolyType.VARCHAR;
                        length = row.getInt( "COLUMN_SIZE" );
                        break;
                    case BINARY:
                    case VARBINARY:
                        type = PolyType.VARBINARY;
                        length = row.getInt( "COLUMN_SIZE" );
                        break;
                    case ARRAY:
                    case OTHER:
                        Optional<ColumnTypeInfo> nativeType = resolveNativeColumnType( cardinalities, typeName, row );
                        if ( nativeType.isPresent() ) {
                            ColumnTypeInfo info = nativeType.get();
                            type = info.type;
                            collectionsType = info.collectionType;
                            length = info.length;
                            scale = info.scale;
                            dimension = info.dimension;
                            cardinality = info.cardinality;
                        }
                        break;
                    default:
                        throw new GenericRuntimeException( "Unsupported data type: " + type.getName() );
                }
                String colName = row.getString( "COLUMN_NAME" ).toLowerCase();
                list.add( new ExportedColumn(
                        colName,
                        type,
                        collectionsType,
                        length,
                        scale,
                        dimension,
                        cardinality,
                        row.getString( "IS_NULLABLE" ).equalsIgnoreCase( "YES" ), !isNativeVectorType( typeName ),
                        requiresSchema() ? row.getString( "TABLE_SCHEM" ) : row.getString( "TABLE_CAT" ),
                        row.getString( "TABLE_NAME" ),
                        row.getString( "COLUMN_NAME" ),
                        row.getInt( "ORDINAL_POSITION" ),
                        primaryKeyColumns.contains( row.getString( "COLUMN_NAME" ) )
                ) );
            }
        }
        return list;
    }


    private List<ExportedForeignKey> readExportedForeignKeysForSingleTable(
            Connection connection,
            String schemaPattern,
            String tableName ) throws SQLException {

        DatabaseMetaData dbmd = connection.getMetaData();
        Map<String, List<ImportedForeignKeyColumn>> foreignKeyColumns = new LinkedHashMap<>();
        try ( ResultSet row = dbmd.getImportedKeys( settings.get( "database" ), schemaPattern, tableName ) ) {
            while ( row.next() ) {
                String name = row.getString( "FK_NAME" );
                String groupKey = name == null || name.isBlank()
                        ? row.getString( "FKTABLE_NAME" ) + "_" + row.getString( "PKTABLE_NAME" ) + "_" + row.getString( "PK_NAME" )
                        : name;
                foreignKeyColumns.computeIfAbsent( groupKey, k -> new ArrayList<>() ).add( new ImportedForeignKeyColumn(
                        name,
                        requiresSchema() ? row.getString( "FKTABLE_SCHEM" ) : row.getString( "FKTABLE_CAT" ),
                        row.getString( "FKTABLE_NAME" ),
                        row.getString( "FKCOLUMN_NAME" ),
                        requiresSchema() ? row.getString( "PKTABLE_SCHEM" ) : row.getString( "PKTABLE_CAT" ),
                        row.getString( "PKTABLE_NAME" ),
                        row.getString( "PKCOLUMN_NAME" ),
                        row.getShort( "KEY_SEQ" ),
                        toForeignKeyOption( row.getShort( "UPDATE_RULE" ) ),
                        toForeignKeyOption( row.getShort( "DELETE_RULE" ) ) ) );
            }
        }

        List<ExportedForeignKey> foreignKeys = new ArrayList<>();
        for ( List<ImportedForeignKeyColumn> columns : foreignKeyColumns.values() ) {
            columns.sort( Comparator.comparingInt( ImportedForeignKeyColumn::keySeq ) );
            ImportedForeignKeyColumn first = columns.get( 0 );
            String name = first.name();
            if ( name == null || name.isBlank() ) {
                name = "fk_" + first.physicalTableName() + "_" + first.referencedPhysicalTableName();
            }
            foreignKeys.add( new ExportedForeignKey(
                    name,
                    first.physicalSchemaName(),
                    first.physicalTableName(),
                    columns.stream().map( ImportedForeignKeyColumn::physicalColumnName ).toList(),
                    first.referencedPhysicalSchemaName(),
                    first.referencedPhysicalTableName(),
                    columns.stream().map( ImportedForeignKeyColumn::referencedPhysicalColumnName ).toList(),
                    first.updateRule(),
                    first.deleteRule() ) );
        }
        return foreignKeys;
    }


    private ForeignKeyOption toForeignKeyOption( short jdbcRule ) {
        return switch ( jdbcRule ) {
            case DatabaseMetaData.importedKeyRestrict, DatabaseMetaData.importedKeyNoAction -> ForeignKeyOption.RESTRICT;
            default -> throw new GenericRuntimeException( "Unsupported foreign key rule from source: " + jdbcRule );
        };
    }


    protected void updateNativePhysical( long allocId ) {
        PhysicalTable table = adapterCatalog.fromAllocation( allocId );
        adapterCatalog.replacePhysical( this.currentJdbcSchema.createJdbcTable( table ) );
    }


    @Override
    public void renameLogicalColumn( long id, String newColumnName ) {
        adapterCatalog.renameLogicalColumn( id, newColumnName );
        adapterCatalog.fields.values().stream().filter( c -> c.id == id ).forEach( c -> updateNativePhysical( c.allocId ) );
    }


    @Override
    public List<PhysicalEntity> createTable( Context context, LogicalTableWrapper logical, AllocationTableWrapper allocation ) {
        PhysicalTable table = adapterCatalog.createTable(
                allocation.physicalSchema,
                allocation.physicalTableName == null ? logical.table.name : allocation.physicalTableName,
                logical.columns.stream().collect( Collectors.toMap( c -> c.id, c -> allocation.physicalColumnNames.getOrDefault( c.id, c.name ) ) ),
                logical.table,
                logical.columns.stream().collect( Collectors.toMap( t -> t.id, t -> t ) ),
                logical.pkIds,
                allocation );

        JdbcTable physical = currentJdbcSchema.createJdbcTable( table );

        adapterCatalog.replacePhysical( physical );

        return List.of( physical );
    }


    @Override
    public void restoreTable( AllocationTable alloc, List<PhysicalEntity> entities, Context context ) {
        PhysicalEntity table = entities.get( 0 );
        updateNamespace( table.namespaceName, table.namespaceId );
        adapterCatalog.addPhysical( alloc, currentJdbcSchema.createJdbcTable( table.unwrapOrThrow( PhysicalTable.class ) ) );
    }


    /**
     * Resolve database-specific column type names that cannot be identified by JDBC.
     *
     * @param typeName {@code TYPE_NAME} from e.g. {@link DatabaseMetaData#getColumns}
     * @param columnRow {@link ResultSet} as current row of {@link
     * java.sql.DatabaseMetaData#getColumns}
     * @return {@link ColumnTypeInfo}
     * @throws SQLException
     */
    protected Optional<ColumnTypeInfo> resolveNativeColumnType( Map<String, CollectionMetadata> metadata, String typeName, ResultSet columnRow ) throws SQLException {
        return Optional.empty();
    }


    protected boolean isNativeVectorType( String typeName ) {
        return false;
    }


    /**
     *
     * @return Map of the form {attribute name -> ColumnMetadata(dims, typeMod)}
     */
    protected Map<String, CollectionMetadata> fetchColumnMetadata( Connection conn, String schema, String table ) throws SQLException {
        return Map.of();
    }


    @Override
    public List<String> getActiveFeatureNames() {
        return dialect.getSupportedFeatures().stream()
                .map( SqlDbFeature::displayName )
                .toList();
    }


    @SuppressWarnings("unused")
    public interface Exclude {

        void renameLogicalColumn( long id, String newColumnName );

        void updateTable( long allocId );


        void createTable( Context context, LogicalTableWrapper logical, AllocationTableWrapper allocationWrapper );

    }


    private record ImportedForeignKeyColumn(
            String name,
            String physicalSchemaName,
            String physicalTableName,
            String physicalColumnName,
            String referencedPhysicalSchemaName,
            String referencedPhysicalTableName,
            String referencedPhysicalColumnName,
            short keySeq,
            ForeignKeyOption updateRule,
            ForeignKeyOption deleteRule ) {

    }


    public record ColumnTypeInfo(
            PolyType type,
            @Nullable PolyType collectionType,
            @Nullable Integer length,
            @Nullable Integer scale,
            @Nullable Integer dimension,
            @Nullable Integer cardinality ) {

    }


    /**
     * Raw PostgreSQL catalog metadata for a single column that is either
     * a typed collection (array, vector) or carries a type modifier.
     *
     * @param arrayDimensions value of {@code pg_attribute.attndims}; 0 for non-arrays
     * @param typeModifier value of {@code pg_attribute.atttypmod} if > 0, else null
     */
    public record CollectionMetadata( int arrayDimensions, @Nullable Integer typeModifier ) {

    }

}
