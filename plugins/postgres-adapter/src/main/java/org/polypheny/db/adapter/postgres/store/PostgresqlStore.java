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

package org.polypheny.db.adapter.postgres.store;


import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.dbcp2.BasicDataSource;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.adapter.DeployMode.DeploySetting;
import org.polypheny.db.adapter.FragmentReadCosts;
import org.polypheny.db.adapter.annotations.AdapterProperties;
import org.polypheny.db.adapter.annotations.AdapterSettingInteger;
import org.polypheny.db.adapter.annotations.AdapterSettingList;
import org.polypheny.db.adapter.annotations.AdapterSettingString;
import org.polypheny.db.adapter.annotations.AdapterSettingsPreset;
import org.polypheny.db.adapter.jdbc.connection.ConnectionFactory;
import org.polypheny.db.adapter.jdbc.connection.ConnectionHandler;
import org.polypheny.db.adapter.jdbc.connection.ConnectionHandlerException;
import org.polypheny.db.adapter.jdbc.connection.TransactionalConnectionFactory;
import org.polypheny.db.adapter.jdbc.stores.AbstractJdbcStore;
import org.polypheny.db.adapter.postgres.PostgresqlSqlDialect;
import org.polypheny.db.adapter.postgres.source.PostgresqlFeature;
import org.polypheny.db.adapter.postgres.source.PostgresqlSource;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalIndex;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.logistic.IndexCategory;
import org.polypheny.db.docker.DockerContainer;
import org.polypheny.db.docker.DockerContainer.HostAndPort;
import org.polypheny.db.docker.DockerInstance;
import org.polypheny.db.docker.DockerManager;
import org.polypheny.db.plugins.PolyPluginManager;
import org.polypheny.db.prepare.Context;
import org.polypheny.db.sql.language.SqlDbFeature;
import org.polypheny.db.transaction.PUID;
import org.polypheny.db.transaction.PUID.Type;
import org.polypheny.db.transaction.PolyXid;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeFamily;
import org.polypheny.db.type.VectorType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.temporal.PolyTime;
import org.polypheny.db.type.entity.temporal.PolyTimestamp;
import org.polypheny.db.util.PasswordGenerator;


@Slf4j
@AdapterProperties(
        name = "PostgreSQL",
        description = "Relational database system optimized for transactional workload that provides an advanced set of features. PostgreSQL is fully ACID compliant and ensures that all requirements are met.",
        usedModes = { DeployMode.REMOTE, DeployMode.DOCKER },
        defaultMode = DeployMode.DOCKER)
@AdapterSettingString(name = "host", defaultValue = "localhost", position = 1,
        description = "Hostname or IP address of the remote PostgreSQL instance.", appliesTo = DeploySetting.REMOTE)
@AdapterSettingInteger(name = "port", defaultValue = 5432, position = 2,
        description = "JDBC port number on the remote PostgreSQL instance.", appliesTo = DeploySetting.REMOTE)
@AdapterSettingString(name = "database", defaultValue = "polypheny", position = 3,
        description = "Name of the database to connect to.", appliesTo = DeploySetting.REMOTE)
@AdapterSettingString(name = "username", defaultValue = "polypheny", position = 4,
        description = "Username to be used for authenticating at the remote instance.", appliesTo = DeploySetting.REMOTE)
@AdapterSettingString(name = "password", defaultValue = "polypheny", position = 5,
        description = "Password to be used for authenticating at the remote instance.", appliesTo = DeploySetting.REMOTE)
@AdapterSettingInteger(name = "maxConnections", defaultValue = 25, position = 6,
        description = "Maximum number of concurrent JDBC connections.")
@AdapterSettingList(
        name = "imageVariant",
        options = { "Default", "pgvector", "PostGIS", "pgvector & PostGIS" },
        defaultValue = "pgvector & PostGIS",
        position = 7,
        description = "PostgreSQL Docker image variant to deploy.",
        appliesTo = DeploySetting.DOCKER
)
@AdapterSettingsPreset(
        name = "Minimal PostgreSQL",
        description = "Plain Docker image, no extensions",
        mode = DeployMode.DOCKER,
        settings = { @AdapterSettingsPreset.Setting(name = "imageVariant", value = "Default"),
                @AdapterSettingsPreset.Setting(name = "maxConnections", value = "25") }
)
@AdapterSettingsPreset(
        name = "Full PostgreSQL",
        description = "Docker image with pgvector & PostGIS extensions installed",
        mode = DeployMode.DOCKER,
        settings = { @AdapterSettingsPreset.Setting(name = "imageVariant", value = "pgvector & PostGIS"),
                @AdapterSettingsPreset.Setting(name = "maxConnections", value = "25") }
)
@AdapterSettingInteger(name = FragmentReadCosts.REQUEST_MICROS, defaultValue = FragmentReadCosts.DEFAULT_REQUEST_MICROS, required = false, modifiable = true,
        description = "Estimated fixed cost of a fragment read request in microseconds.")
@AdapterSettingInteger(name = FragmentReadCosts.SCAN_ROW_NANOS, defaultValue = FragmentReadCosts.DEFAULT_SCAN_ROW_NANOS, required = false, modifiable = true,
        description = "Estimated transfer and processing cost per scanned fragment row in nanoseconds.")
@AdapterSettingInteger(name = FragmentReadCosts.LOOKUP_KEY_NANOS, defaultValue = FragmentReadCosts.DEFAULT_LOOKUP_KEY_NANOS, required = false, modifiable = true,
        description = "Estimated cost per fetched primary key, including transfer, in nanoseconds.")
public class PostgresqlStore extends AbstractJdbcStore {

    private static final int POSTGRESQL_TEXT_VARCHAR_PRECISION = 10 * 1024 * 1024;
    private static final long POSTGRES_EPOCH_MILLIS = Instant.parse( "2000-01-01T00:00:00Z" ).toEpochMilli();
    // PostgreSQL's finite timestamp bounds, converted from microseconds since 2000.
    private static final long MIN_TIMESTAMP_MILLIS = POSTGRES_EPOCH_MILLIS - 211_813_488_000_000L;
    private static final long END_TIMESTAMP_MILLIS = POSTGRES_EPOCH_MILLIS + 9_223_371_331_200_000L;
    @Getter
    private final List<PolyType> unsupportedTypes = ImmutableList.of( PolyType.ARRAY, PolyType.MAP );
    private String host;
    private int port;
    private String database;
    private String username;
    private DockerContainer container;


    public PostgresqlStore( final long storeId, final String uniqueName, final Map<String, String> settings, final DeployMode mode ) {
        super( storeId, uniqueName, settings, mode, new PostgresqlSqlDialect(), true );
    }


    private static String getConnectionUrl( final String dbHostname, final int dbPort, final String dbName ) {
        // PgJDBC's binary TIME decoder cannot represent the PostgreSQL value 24:00:00.
        return String.format( "jdbc:postgresql://%s:%d/%s?binaryTransferDisable=TIME", dbHostname, dbPort, dbName );
    }


    @Override
    public PolyString normalizeVarcharAssignment( PolyString value, int precision ) {
        String text = value.value;
        int length = text.codePointCount( 0, text.length() );
        return precision >= 0 && length > precision ? trimVarcharAssignmentSpaces( value, text.offsetByCodePoints( 0, precision ) ) : value;
    }


    @Override
    public boolean supportsTemporalSourceValue( PolyValue value ) {
        return !value.isTimestamp() || isTimestampInRange( value.asTimestamp().getMillisSinceEpoch() );
    }


    @Override
    public PolyValue foldTemporalSourcePrecision( PolyValue value, int precision, boolean extractingTime ) {
        int unit = switch ( precision ) {
            case 0 -> 1_000;
            case 1 -> 100;
            case 2 -> 10;
            default -> 1;
        };
        long millis = value.asTemporal().getMillisSinceEpoch();
        int remainder = Math.floorMod( millis, unit );
        if ( remainder == 0 ) {
            return value;
        }
        // PostgreSQL rounds exact halves away from its 2000 epoch (midnight for TIME).
        boolean roundUp = remainder > unit / 2
                || (remainder == unit / 2 && (value.isTime() || millis >= POSTGRES_EPOCH_MILLIS));
        long rounded = Math.addExact( millis, roundUp ? unit - remainder : -remainder );
        if ( value.isTime() ) {
            return PolyTime.of( Math.toIntExact( rounded ) );
        }
        if ( !extractingTime && !isTimestampInRange( rounded ) ) {
            throw new ArithmeticException( "Timestamp outside PostgreSQL range" );
        }
        return PolyTimestamp.of( rounded );
    }


    private static boolean isTimestampInRange( long millis ) {
        return millis >= MIN_TIMESTAMP_MILLIS && millis < END_TIMESTAMP_MILLIS;
    }


    @Override
    public ConnectionFactory deployDocker( int instanceId ) {
        database = "postgres";
        username = "postgres";

        PostgresqlImageVariant variant = PostgresqlImageVariant.valueOf(
                settings.getOrDefault( "imageVariant", PostgresqlImageVariant.PGVECTOR_POSTGIS.name() ).toUpperCase().replace( " & ", "_" ) );
        if ( settings.getOrDefault( "deploymentId", "" ).isEmpty() ) {
            if ( settings.getOrDefault( "password", "polypheny" ).equals( "polypheny" ) ) {
                settings.put( "password", PasswordGenerator.generatePassword() );
                updateSettings( settings );
            }
            DockerInstance instance = DockerManager.getInstance().getInstanceById( instanceId )
                    .orElseThrow( () -> new GenericRuntimeException( "No docker instance with id " + instanceId ) );
            try {
                container = instance.newBuilder( variant.imageName, getUniqueName() )
                        .withEnvironmentVariable( "POSTGRES_PASSWORD", settings.get( "password" ) )
                        .createAndStart();
            } catch ( IOException e ) {
                throw new GenericRuntimeException( e );
            }

            if ( !container.waitTillStarted( this::testDockerConnection, 15000 ) ) {
                container.destroy();
                throw new GenericRuntimeException( "Failed to connect to postgres container" );
            }

            deploymentId = container.getContainerId();
            settings.put( "deploymentId", deploymentId );
            updateSettings( settings );
        } else {
            deploymentId = settings.get( "deploymentId" );
            DockerManager.getInstance(); // Make sure docker instances are loaded. Very hacky, but it works.
            container = DockerContainer.getContainerByUUID( deploymentId )
                    .orElseThrow( () -> new GenericRuntimeException( "Could not find docker container with id " + deploymentId ) );
            if ( !testDockerConnection() ) {
                throw new GenericRuntimeException( "Could not connect to container" );
            }
        }
        dialect.addSupportedFeatures( variant.features );

        return createConnectionFactory();
    }


    @Override
    protected ConnectionFactory deployRemote() {
        host = settings.get( "host" );
        port = Integer.parseInt( settings.get( "port" ) );
        database = settings.get( "database" );
        username = settings.get( "username" );
        if ( !testConnection() ) {
            throw new GenericRuntimeException( "Unable to connect" );
        }
        ConnectionFactory factory = createConnectionFactory();
        try {
            PolyXid xid = PolyXid.generateLocalTransactionIdentifier( PUID.EMPTY_PUID, PUID.EMPTY_PUID );
            ConnectionHandler handler = factory.getOrCreateConnectionHandler( xid );
            try ( java.sql.Statement statement = handler.getStatement() ) {
                Connection connection = statement.getConnection();
                Set<SqlDbFeature> features = PostgresqlSource.detectFeatures( connection );
                dialect.addSupportedFeatures( features );
            }
        } catch ( ConnectionHandlerException | SQLException e ) {
            log.error( "Could not query feature information on remote PostgreSQL store.", e );
        }
        return factory;
    }


    private ConnectionFactory createConnectionFactory() {
        BasicDataSource dataSource = new BasicDataSource();
        dataSource.setDriverClassName( "org.postgresql.Driver" );

        final String connectionUrl = getConnectionUrl( host, port, database );
        dataSource.setUrl( connectionUrl );
        dataSource.setUsername( username );
        dataSource.setPassword( settings.get( "password" ) );
        dataSource.setDefaultTransactionIsolation( Connection.TRANSACTION_READ_UNCOMMITTED );
        dataSource.setDriverClassLoader( PolyPluginManager.getMainClassLoader() );
        return new TransactionalConnectionFactory( dataSource, Integer.parseInt( settings.get( "maxConnections" ) ), dialect );
    }


    @Override
    public void createUdfs() {
        PolyXid xid = PolyXid.generateLocalTransactionIdentifier( PUID.randomPUID( Type.CONNECTION ), PUID.randomPUID( Type.CONNECTION ) );
        try {
            ConnectionHandler ch = connectionFactory.getOrCreateConnectionHandler( xid );
            ch.executeUpdate( "DROP FUNCTION IF EXISTS ROUND(float,int)" );
            ch.executeUpdate( "DROP FUNCTION IF EXISTS MIN(boolean)" );
            ch.executeUpdate( "DROP FUNCTION IF EXISTS MAX(boolean)" );
            ch.executeUpdate( "DROP FUNCTION IF EXISTS DOW_SUNDAY(timestamp)" );
            ch.executeUpdate( "CREATE FUNCTION ROUND(float,int) RETURNS NUMERIC AS $$ SELECT ROUND($1::numeric,$2); $$ language SQL IMMUTABLE;" );
            ch.executeUpdate( "CREATE FUNCTION MIN(boolean) RETURNS INT AS $$ SELECT MIN($1::int); $$ language SQL IMMUTABLE;" );
            ch.executeUpdate( "CREATE FUNCTION MAX(boolean) RETURNS INT AS $$ SELECT MAX($1::int); $$ language SQL IMMUTABLE;" );
            ch.executeUpdate( "CREATE FUNCTION DOW_SUNDAY(timestamp) RETURNS INT AS $$ SELECT EXTRACT(DOW FROM $1::timestamp) + 1; $$ language SQL IMMUTABLE;" );
            ch.commit();
        } catch ( ConnectionHandlerException | SQLException e ) {
            log.error( "Error while creating udfs on Postgres", e );
        }
    }


    /**
     * <p>Generally the docker images already have the extension registered.
     * This is merely used as a safeguard.</p>
     */
    @Override
    public void registerFeatures() {
        PolyXid xid = PolyXid.generateLocalTransactionIdentifier( PUID.randomPUID( Type.CONNECTION ), PUID.randomPUID( Type.CONNECTION ) );
        try {
            ConnectionHandler ch = connectionFactory.getOrCreateConnectionHandler( xid );
            for ( PostgresqlFeature f : PostgresqlFeature.values() ) {
                if ( f.isSupported( dialect ) ) {
                    ch.executeUpdate( f.getFeatureRegistrationQuery() );
                }
            }
            ch.commit();
        } catch ( ConnectionHandlerException | SQLException e ) {
            log.error( "Error while registering features (CREATE EXTENSION) on Postgres", e );
        }
    }


    @Override
    public void updateColumnType( Context context, long allocId, LogicalColumn newCol ) {
        PhysicalColumn old = adapterCatalog.getColumn( newCol.id, allocId );
        AlgDataType oldAlg = old.getAlgDataType( AlgDataTypeFactory.DEFAULT );
        AlgDataType newAlg = newCol.getAlgDataType( AlgDataTypeFactory.DEFAULT );

        if ( oldAlg instanceof VectorType oldVec
                && newAlg instanceof VectorType newVec
                && dialect.vectorPushdownTypeIsPresent( oldVec.getVectorElementType() )
                && dialect.vectorPushdownTypeIsPresent( newVec.getVectorElementType() )
                && oldVec.getVectorElementType() != VectorType.ElementType.BIT
                && oldVec.getCardinality() != newVec.getCardinality() ) {
            throw new GenericRuntimeException(
                    "Cannot change dimension of vector(%d) to vector(%d) on PostgreSQL. "
                            + "pgvector does not support resizing float vector dimensions. "
                            + "Drop and recreate the column.",
                    oldVec.getCardinality(), newVec.getCardinality() );
        }
        PhysicalColumn column = adapterCatalog.updateColumnType( allocId, newCol );

        PhysicalTable physicalTable = adapterCatalog.fromAllocation( allocId );

        StringBuilder builder = new StringBuilder();
        builder.append( "ALTER TABLE " )
                .append( dialect.quoteIdentifier( physicalTable.namespaceName ) )
                .append( "." )
                .append( dialect.quoteIdentifier( physicalTable.name ) );
        builder.append( " ALTER COLUMN " ).append( dialect.quoteIdentifier( column.name ) );

        AlgDataType algType = column.getAlgDataType( AlgDataTypeFactory.DEFAULT );
        String typeString;
        if ( algType instanceof VectorType vectorType && dialect.vectorPushdownTypeIsPresent( vectorType.getVectorElementType() ) ) {
            typeString = dialect.getTypeString( vectorType.getVectorElementType() ) +
                    "(" + (column.cardinality != null && column.cardinality > 0 ? column.cardinality : "") + ")";
        } else {
            StringBuilder typeBuilder = new StringBuilder();
            typeBuilder.append( getTypeString( column.type ) );
            if ( column.collectionsType != null ) {
                typeBuilder.append( " " ).append( column.collectionsType );
            }
            if ( column.length != null && doesTypeUseLength( column.type ) ) {
                typeBuilder.append( "(" );
                typeBuilder.append( column.length );
                if ( column.scale != null ) {
                    typeBuilder.append( "," ).append( column.scale );
                }
                typeBuilder.append( ")" );
            }
            typeString = typeBuilder.toString();
        }

        PolyType targetType = getPostgresDdlType( column );
        builder.append( " TYPE " ).append( getTypeString( targetType ) );
        if ( column.collectionsType != null && targetType == column.type ) {
            builder.append( " " ).append( column.collectionsType );
        }
        if ( column.length != null && doesTypeUseLength( targetType ) ) {
            builder.append( "(" );
            builder.append( column.length );
            if ( column.scale != null ) {
                builder.append( "," ).append( column.scale );
            }
            builder.append( ")" );
        }
        builder.append( " USING " )
                .append( dialect.quoteIdentifier( column.name ) )
                .append( "::" )
                .append( getTypeString( targetType ) );

        if ( column.collectionsType != null && targetType == column.type ) {
            builder.append( " " ).append( column.collectionsType );
        }
        executeUpdate( builder, context );

        updateNativePhysical( allocId );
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

        builder.append( " USING " );
        switch ( index.method ) {
            case "btree":
            case "btree_unique":
                builder.append( "btree" );
                break;
            case "hash":
            case "hash_unique":
                builder.append( "hash" );
                break;
            case "gin":
            case "gin_unique":
                builder.append( "gin" );
                break;
            case "brin":
                builder.append( "brin" );
                break;
            case "hnsw":
                builder.append( "hnsw " );
                break;
            case "ivfflat":
                builder.append( "ivfflat " );
                break;
            default:
                throw new GenericRuntimeException( "Unknown index method: " + index.method );
        }

        builder.append( "(" );
        boolean first = true;
        for ( long columnId : index.key.fieldIds ) {
            if ( !first ) {
                builder.append( ", " );
            }
            first = false;
            builder.append( dialect.quoteIdentifier( getPhysicalColumnName( columnId ) ) ).append( " " );
        }
        String metric = index.options.getOrDefault( "metric", "L2" ).toUpperCase();
        if ( index.method.equals( "hnsw" ) ) {
            String operatorClass = switch ( metric ) {
                case "L1" -> "vector_l1_ops";
                case "L2" -> "vector_l2_ops";
                case "COSINE" -> "vector_cosine_ops";
                case "INNER_PRODUCT" -> "vector_ip_ops";
                case "HAMMING" -> "bit_hamming_ops";
                case "JACCARD" -> "bit_jaccard_ops";
                default -> throw new GenericRuntimeException( "Unsupported distance metric for pgvector HNSW indexes: " + metric );
            };
            builder.append( " " ).append( operatorClass );
        } else if ( index.method.equals( "ivfflat" ) ) {
            String operatorClass = switch ( metric ) {
                case "L2" -> "vector_l2_ops";
                case "COSINE" -> "vector_cosine_ops";
                case "INNER_PRODUCT" -> "vector_ip_ops";
                case "HAMMING" -> "bit_hamming_ops";
                default -> throw new GenericRuntimeException( "Unsupported distance metric for pgvector IVFFlat indexes: " + metric );
            };
            builder.append( " " ).append( operatorClass );
        }
        builder.append( ")" );
        if ( index.method.equals( "hnsw" ) ) {
            List<String> params = new ArrayList<>();
            if ( index.options.containsKey( "m" ) ) {
                params.add( "m = " + Integer.parseInt( index.options.get( "m" ) ) );
            }
            if ( index.options.containsKey( "ef_construction" ) ) {
                params.add( "ef_construction = " + Integer.parseInt( index.options.get( "ef_construction" ) ) );
            }
            if ( !params.isEmpty() ) {
                builder.append( " WITH (" ).append( String.join( ", ", params ) ).append( ")" );
            }
        } else if ( index.method.equals( "ivfflat" ) && index.options.containsKey( "lists" ) ) {
            builder.append( " WITH (lists = " ).append( Integer.parseInt( index.options.get( "lists" ) ) ).append( ")" );
        }

        executeUpdate( builder, context );

        return physicalIndexName;
    }


    @Override
    public void dropIndex( Context context, LogicalIndex index, long allocId ) {
        PhysicalTable table = adapterCatalog.fromAllocation( allocId );
        String physicalIndexName = getPhysicalIndexName( table.id, index.id );

        StringBuilder builder = new StringBuilder();
        builder.append( "DROP INDEX " );
        builder.append( dialect.quoteIdentifier( physicalIndexName ) );
        executeUpdate( builder, context );
    }


    @Override
    public List<IndexMethodModel> getAvailableIndexMethods() {
        List<IndexMethodModel> methods = new ArrayList<>( List.of(
                new IndexMethodModel( "btree", "B-TREE" ),
                new IndexMethodModel( "hash", "HASH" ),
                new IndexMethodModel( "gin", "GIN (Generalized Inverted Index)" ),
                new IndexMethodModel( "brin", "BRIN (Block Range index)" ) )
        );

        if ( dialect.supportsVector() ) {
            List<IndexParameterModel> hnswParams = List.of(
                    new IndexParameterModel(
                            "metric",
                            "Distance Metric",
                            "ENUM",
                            List.of( "L1", "L2", "COSINE", "INNER_PRODUCT", "JACCARD", "HAMMING" ),
                            "L2" ),
                    new IndexParameterModel(
                            "m",
                            "Max number of connections per layer (m)",
                            "INTEGER",
                            null,
                            "16"
                    ),
                    new IndexParameterModel(
                            "ef_construction",
                            "Size of the dynamic candidate list for constructing the graph (efConstruction)",
                            "INTEGER",
                            null,
                            "64"
                    )
            );
            List<IndexParameterModel> ivfflatParams = List.of(
                    new IndexParameterModel(
                            "metric",
                            "Distance Metric",
                            "ENUM",
                            List.of( "L2", "COSINE", "INNER_PRODUCT", "HAMMING" ),
                            "L2"
                    ),
                    new IndexParameterModel(
                            "lists",
                            "Number of lists the vectors are divided into",
                            "INTEGER",
                            null,
                            "100"
                    )
            );
            methods.add( new IndexMethodModel(
                    "hnsw",
                    "HNSW (Hierarchical Navigable Small World)",
                    IndexCategory.VECTOR,
                    hnswParams
            ) );
            methods.add( new IndexMethodModel(
                    "ivfflat",
                    "IVFFlat (Inverted File Flat)",
                    IndexCategory.VECTOR,
                    ivfflatParams
            ) );
        }
        return ImmutableList.copyOf( methods );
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
    protected void reloadSettings( List<String> updatedSettings ) {
        // TODO: Implement disconnect and reconnect to PostgreSQL instance.
    }


    private PolyType getPostgresDdlType( PhysicalColumn column ) {
        if ( column.type == PolyType.VARCHAR && column.length != null && column.length >= POSTGRESQL_TEXT_VARCHAR_PRECISION ) {
            return PolyType.TEXT;
        }
        return column.type;
    }


    @Override
    protected String getTypeString( PolyType type ) {
        if ( type.getFamily() == PolyTypeFamily.MULTIMEDIA ) {
            return "BYTEA";
        }
        return switch ( type ) {
            case BOOLEAN -> "BOOLEAN";
            case VARBINARY -> "BYTEA";
            case TINYINT, SMALLINT -> "SMALLINT";
            case INTEGER -> "INT";
            case BIGINT -> "BIGINT";
            case REAL -> "REAL";
            case DOUBLE -> "FLOAT";
            case DECIMAL -> "DECIMAL";
            case VARCHAR -> "VARCHAR";
            case JSON, TEXT -> "TEXT";
            case GEOMETRY -> {
                if ( !dialect.supportsPostGIS() ) {
                    throw new GenericRuntimeException( "GEOMETRY type requires PostGIS" );
                }
                yield "GEOMETRY";
            }
            case DATE -> "DATE";
            case TIME -> "TIME";
            case TIMESTAMP -> "TIMESTAMP";
            case ARRAY -> "[]";
            default -> throw new GenericRuntimeException( "Unknown type: " + type.name() );
        };
    }


    @Override
    public boolean doesTypeUseLength( PolyType type ) {
        return switch ( type ) {
            case VARBINARY -> false;
            default -> super.doesTypeUseLength( type );
        };
    }


    @Override
    public String getDefaultPhysicalSchemaName() {
        return "public";
    }


    private boolean testDockerConnection() {
        if ( container == null ) {
            return false;
        }

        HostAndPort hp = container.connectToContainer( 5432 );
        this.host = hp.host();
        this.port = hp.port();

        return testConnection();
    }


    private boolean testConnection() {
        ConnectionFactory connectionFactory = null;
        ConnectionHandler handler = null;

        try {
            connectionFactory = createConnectionFactory();

            PolyXid randomXid = PolyXid.generateLocalTransactionIdentifier( PUID.randomPUID( Type.NODE ), PUID.randomPUID( Type.TRANSACTION ) );
            handler = connectionFactory.getOrCreateConnectionHandler( randomXid );
            ResultSet resultSet = handler.executeQuery( "SELECT 1" );

            if ( resultSet.isBeforeFirst() ) {
                handler.commit();
                connectionFactory.close();
                return true;
            }
        } catch ( Exception e ) {
            // ignore
        }
        if ( handler != null ) {
            try {
                handler.commit();
            } catch ( ConnectionHandlerException e ) {
                // ignore
            }
        }
        if ( connectionFactory != null ) {
            try {
                connectionFactory.close();
            } catch ( SQLException e ) {
                // ignore
            }
        }

        return false;
    }


    @Override
    public void restoreTable( AllocationTable alloc, List<PhysicalEntity> entities, Context context ) {
        PhysicalEntity table = entities.get( 0 );
        updateNamespace( table.namespaceName, table.namespaceId );
        adapterCatalog.addPhysical( alloc, currentJdbcSchema.createJdbcTable( table.unwrapOrThrow( PhysicalTable.class ) ) );
    }

}
