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


import com.google.common.collect.ImmutableList;
import java.io.File;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.dbcp2.BasicDataSource;
import org.hsqldb.persist.HsqlDatabaseProperties;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.adapter.annotations.AdapterProperties;
import org.polypheny.db.adapter.annotations.AdapterSettingInteger;
import org.polypheny.db.adapter.annotations.AdapterSettingList;
import org.polypheny.db.adapter.jdbc.connection.ConnectionFactory;
import org.polypheny.db.adapter.jdbc.connection.ConnectionHandlerException;
import org.polypheny.db.adapter.jdbc.connection.TransactionalConnectionFactory;
import org.polypheny.db.adapter.jdbc.stores.AbstractJdbcStore;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.logical.LogicalIndex;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.plugins.PolyPluginManager;
import org.polypheny.db.prepare.Context;
import org.polypheny.db.transaction.PUID;
import org.polypheny.db.transaction.PUID.Type;
import org.polypheny.db.transaction.PolyXid;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeFamily;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;


@Slf4j
@AdapterProperties(
        name = "HSQLDB",
        description = "Java-based relational database system. It supports an in-memory and a persistent file based mode. Deploying a HSQLDB instance requires no additional dependencies to be installed or servers to be set up.",
        usedModes = DeployMode.EMBEDDED,
        defaultMode = DeployMode.EMBEDDED)
@AdapterSettingList(name = "tableType", options = { "Memory", "Cached" }, position = 1, defaultValue = "Memory")
@AdapterSettingInteger(name = "maxConnections", defaultValue = 25)
@AdapterSettingInteger(name = "cacheSizeKiB", subOf = "tableType_Cached", required = false, modifiable = true, defaultValue = 0,
        description = "Data cache budget in KiB for file-based stores with cached tables. Zero keeps the native setting. Changes take effect after restart.")
@AdapterSettingList(name = "trxControlMode", options = { "locks", "mvlocks", "mvcc" }, defaultValue = "mvcc")
@AdapterSettingList(name = "trxIsolationLevel", options = { "read_committed", "serializable" }, defaultValue = "read_committed")
@AdapterSettingList(name = "type", options = { "Memory", "File" }, defaultValue = "Memory")
public class HsqldbStore extends AbstractJdbcStore {

    private static final int LEGACY_TEXT_PRECISION = 200_000;


    public HsqldbStore( final long storeId, final String uniqueName, final Map<String, String> settings, final DeployMode mode ) {
        super( storeId, uniqueName, settings, mode, HsqldbSqlDialect.DEFAULT, settings.get( "type" ).equals( "File" ) );
    }


    @Override
    public PolyString normalizeVarcharAssignment( PolyString value, int precision ) {
        return trimVarcharAssignmentSpaces( value, precision );
    }


    @Override
    public void restoreTable( AllocationTable alloc, List<PhysicalEntity> entities, Context context ) {
        if ( isPersistent() ) {
            for ( PhysicalEntity entity : entities ) {
                PhysicalTable table = entity.unwrapOrThrow( PhysicalTable.class );
                // Include arrays which the JDBC store represents as TEXT on HSQLDB.
                List<String> textColumns = table.columns.stream()
                        .filter( c -> c.type == PolyType.TEXT || c.dimension != null )
                        .map( c -> dialect.quoteIdentifier( c.name ) ).toList();
                if ( !textColumns.isEmpty() ) {
                    String tableName = dialect.quoteIdentifier( table.namespaceName ) + "." + dialect.quoteIdentifier( table.name );
                    Transaction transaction = context.getStatement().getTransaction();
                    transaction.registerInvolvedAdapter( this );
                    try ( Statement statement = connectionFactory.getOrCreateConnectionHandler( transaction.getXid() ).getStatement() ) {
                        widenLegacyTextColumns( statement, tableName, textColumns );
                    } catch ( SQLException | ConnectionHandlerException e ) {
                        throw new GenericRuntimeException( "Could not restore TEXT columns of " + tableName, e );
                    }
                }
            }
        }
        super.restoreTable( alloc, entities, context );
    }


    static void widenLegacyTextColumns( Statement statement, String quotedTable, List<String> quotedColumns ) throws SQLException {
        List<String> legacy = new ArrayList<>();
        try ( ResultSet result = statement.executeQuery( "SELECT " + String.join( ", ", quotedColumns ) + " FROM " + quotedTable + " WHERE FALSE" ) ) {
            ResultSetMetaData metadata = result.getMetaData();
            for ( int i = 1; i <= metadata.getColumnCount(); i++ ) {
                if ( metadata.getColumnType( i ) == Types.VARCHAR && metadata.getPrecision( i ) == LEGACY_TEXT_PRECISION ) {
                    legacy.add( quotedColumns.get( i - 1 ) );
                }
            }
        }
        for ( String column : legacy ) {
            statement.executeUpdate( "ALTER TABLE " + quotedTable + " ALTER COLUMN " + column + " SET DATA TYPE " + HsqldbSqlDialect.TEXT_TYPE );
        }
    }


    @Override
    protected ConnectionFactory deployEmbedded() {
        if ( RuntimeConfig.TWO_PC_MODE.getBoolean() ) {
            // TODO MV: implement
            throw new GenericRuntimeException( "2PC Mode is not implemented" );
        } else {
            BasicDataSource dataSource = new BasicDataSource();
            dataSource.setDriverClassName( "org.hsqldb.jdbcDriver" );
            String trxSettings = ";hsqldb.tx=" + settings.get( "trxControlMode" ) + ";hsqldb.tx_level=" + settings.get( "trxIsolationLevel" );
            if ( settings.get( "tableType" ).equals( "Memory" ) ) {
                trxSettings += ";hsqldb.default_table_type=memory";
            } else {
                trxSettings += ";hsqldb.default_table_type=cached";
            }
            if ( settings.get( "type" ).equals( "Memory" ) ) {
                dataSource.setUrl( "jdbc:hsqldb:mem:" + getUniqueName() + trxSettings );
            } else {
                File path = PolyphenyHomeDirManager.getInstance().registerNewFolder( "data/hsqldb/" + getAdapterId() );
                int cacheSize = fileCacheSize( settings );
                if ( cacheSize > 0 ) {
                    // HSQLDB only takes this URL property into account when creating a database.
                    trxSettings += ";" + HsqlDatabaseProperties.hsqldb_cache_size + "=" + cacheSize;
                }
                dataSource.setUrl( "jdbc:hsqldb:file:" + path + trxSettings );
            }
            dataSource.setUsername( "sa" );
            dataSource.setPassword( "" );
            dataSource.setDefaultTransactionIsolation( Connection.TRANSACTION_READ_COMMITTED );
            dataSource.setDriverClassLoader( PolyPluginManager.getMainClassLoader() );
            return new TransactionalConnectionFactory( dataSource, Integer.parseInt( settings.get( "maxConnections" ) ), dialect );
        }
    }


    @Override
    public String addIndex( Context context, LogicalIndex index, AllocationTable allocation ) {
        PhysicalTable physical = adapterCatalog.fromAllocation( allocation.id );

        String physicalIndexName = getPhysicalIndexName( physical.id, index.id );

        StringBuilder builder = new StringBuilder();
        builder.append( "CREATE " );
        if ( index.unique ) {
            builder.append( "UNIQUE INDEX " );
        } else {
            builder.append( "INDEX " );
        }

        builder.append( dialect.quoteIdentifier( physicalIndexName ) );
        builder.append( " ON " )
                .append( dialect.quoteIdentifier( physical.namespaceName ) )
                .append( "." )
                .append( dialect.quoteIdentifier( physical.name ) );

        builder.append( "(" );
        boolean first = true;
        for ( long columnId : index.key.fieldIds ) {
            if ( !first ) {
                builder.append( ", " );
            }
            first = false;
            builder.append( dialect.quoteIdentifier( getPhysicalColumnName( columnId ) ) ).append( " " );
        }
        builder.append( ")" );
        executeUpdate( builder, context );
        return physicalIndexName;
    }


    @Override
    public void dropIndex( Context context, LogicalIndex index, long allocId ) {

        PhysicalTable physical = adapterCatalog.fromAllocation( allocId );

        String physicalIndexName = getPhysicalIndexName( physical.id, index.id );

        StringBuilder builder = new StringBuilder();
        builder.append( "DROP INDEX " );
        builder.append( dialect.quoteIdentifier( physicalIndexName ) );
        executeUpdate( builder, context );

    }


    @Override
    public List<IndexMethodModel> getAvailableIndexMethods() {
        return ImmutableList.of(
                new IndexMethodModel( "default", "Default" )
        );
    }


    @Override
    public IndexMethodModel getDefaultIndexMethod() {
        return getAvailableIndexMethods().get( 0 );
    }


    @Override
    public List<FunctionalIndexInfo> getFunctionalIndexes( LogicalTable catalogTable ) {
        return ImmutableList.of();
    }


    @Override
    public void shutdown() {
        try {
            // TODO MV: Find better solution then generating random XID
            connectionFactory.getOrCreateConnectionHandler( PolyXid.generateLocalTransactionIdentifier( PUID.randomPUID( Type.NODE ), PUID.randomPUID( Type.TRANSACTION ) ) ).execute( "SHUTDOWN" );
        } catch ( SQLException | ConnectionHandlerException e ) {
            log.warn( "Exception while shutting down {}", getUniqueName(), e );
        }
        super.shutdown();
    }


    @Override
    public synchronized void updateSettings( Map<String, String> changes ) {
        // The catalog stores the entire settings map, including the location of persistent data.
        Map<String, String> updated = new HashMap<>( settings );
        updated.putAll( changes );
        super.updateSettings( updated );
    }


    @Override
    protected List<String> applySettings( Map<String, String> updated ) {
        applyCacheSizeChange( connectionFactory, fileCacheSize( settings ), fileCacheSize( updated ) );
        return super.applySettings( updated );
    }


    static void applyCacheSizeChange( ConnectionFactory connections, int previousSize, int cacheSize ) {
        if ( cacheSize > 0 && cacheSize != previousSize ) {
            // Write the native setting before accepting the change. The file cache opens with it on restart.
            try ( Connection connection = connections.getFreshConnection(); Statement sql = connection.createStatement() ) {
                sql.executeUpdate( "SET FILES CACHE SIZE " + cacheSize );
                // Recovery opens the file cache from the script before replaying the transaction log.
                sql.executeUpdate( "CHECKPOINT" );
            } catch ( SQLException e ) {
                throw new GenericRuntimeException( "Could not set the HSQLDB data cache size", e );
            }
        }
    }


    static int fileCacheSize( Map<String, String> settings ) {
        if ( !"File".equals( settings.get( "type" ) ) || !"Cached".equals( settings.get( "tableType" ) ) ) {
            return 0;
        }
        int size = Integer.parseInt( settings.getOrDefault( "cacheSizeKiB", "0" ) );
        if ( size != 0 && !HsqlDatabaseProperties.validateProperty( HsqlDatabaseProperties.hsqldb_cache_size, size ) ) {
            var range = HsqlDatabaseProperties.getMeta( HsqlDatabaseProperties.hsqldb_cache_size );
            throw new GenericRuntimeException( "cacheSizeKiB must be 0 or between %d and %d", range.propRangeLow, range.propRangeHigh );
        }
        return size;
    }


    @Override
    protected void reloadSettings( List<String> updatedSettings ) {
        // Cache changes become active when HSQLDB reopens its data file.
    }


    @Override
    protected String getTypeString( PolyType type ) {
        if ( type.getFamily() == PolyTypeFamily.MULTIMEDIA ) {
            return "BLOB(" + RuntimeConfig.UI_UPLOAD_SIZE_MB.getInteger() + "M)";
        }
        return switch ( type ) {
            case BOOLEAN -> "BOOLEAN";
            case VARBINARY -> "VARBINARY";
            case TINYINT -> "TINYINT";
            case SMALLINT -> "SMALLINT";
            case INTEGER -> "INT";
            case BIGINT -> "BIGINT";
            case REAL -> "REAL";
            case DOUBLE -> "FLOAT";
            case DECIMAL -> "DECIMAL";
            case VARCHAR -> "VARCHAR";
            case DATE -> "DATE";
            case TIME -> "TIME";
            case TIMESTAMP -> "TIMESTAMP";
            case ARRAY -> "LONGVARCHAR";
            case TEXT -> HsqldbSqlDialect.TEXT_TYPE;
            case JSON, NODE, EDGE, DOCUMENT, GEOMETRY -> "LONGVARCHAR";
            default -> throw new GenericRuntimeException( "Unknown type: " + type.name() );
        };
    }


    @Override
    public String getDefaultPhysicalSchemaName() {
        return "PUBLIC";
    }


}
