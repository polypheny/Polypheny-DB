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

package org.polypheny.db.ddl;


import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Value;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import org.polypheny.db.adapter.Adapter;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.adapter.DataSource;
import org.polypheny.db.adapter.DataStore;
import org.polypheny.db.adapter.DataStore.IndexMethodModel;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.adapter.DocumentDataSource.ExportedDocument;
import org.polypheny.db.adapter.RelationalDataSource.ExportedColumn;
import org.polypheny.db.adapter.RelationalDataSource.ExportedForeignKey;
import org.polypheny.db.adapter.index.IndexManager;
import org.polypheny.db.algebra.AlgCollation;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.BiAlg;
import org.polypheny.db.algebra.SingleAlg;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.logical.relational.LogicalRelScan;
import org.polypheny.db.algebra.logical.relational.LogicalRelViewScan;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentMappingRulesValidator;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.catalogs.AdapterCatalog;
import org.polypheny.db.catalog.catalogs.AllocationRelationalCatalog;
import org.polypheny.db.catalog.catalogs.LogicalRelationalCatalog;
import org.polypheny.db.catalog.IdBuilder;
import org.polypheny.db.catalog.entity.LogicalAdapter;
import org.polypheny.db.catalog.entity.LogicalAdapter.AdapterType;
import org.polypheny.db.catalog.entity.LogicalConstraint;
import org.polypheny.db.catalog.entity.MaterializedCriteria;
import org.polypheny.db.catalog.entity.MaterializedCriteria.CriteriaType;
import org.polypheny.db.catalog.entity.allocation.AllocationCollection;
import org.polypheny.db.catalog.entity.allocation.AllocationColumn;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.allocation.AllocationGraph;
import org.polypheny.db.catalog.entity.allocation.AllocationPartition;
import org.polypheny.db.catalog.entity.allocation.AllocationPartitionGroup;
import org.polypheny.db.catalog.entity.allocation.AllocationPlacement;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.allocation.AllocationTableWrapper;
import org.polypheny.db.catalog.entity.logical.LogicalCollection;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalForeignKey;
import org.polypheny.db.catalog.entity.logical.LogicalGenericKey;
import org.polypheny.db.catalog.entity.logical.LogicalGraph;
import org.polypheny.db.catalog.entity.logical.LogicalIndex;
import org.polypheny.db.catalog.entity.logical.LogicalKey;
import org.polypheny.db.catalog.entity.logical.LogicalMaterializedView;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalPrimaryKey;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.logical.LogicalTableWrapper;
import org.polypheny.db.catalog.entity.logical.LogicalView;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.physical.PhysicalCollection;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.mapping.DocumentMappingState;
import org.polypheny.db.catalog.mapping.RelToDocumentMappingState;
import org.polypheny.db.catalog.mapping.RelMappingState;
import org.polypheny.db.catalog.entity.mapping.rules.RelConstantColumnMappingRule;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.logistic.Collation;
import org.polypheny.db.catalog.logistic.ConstraintType;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.DataPlacementRole;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.ForeignKeyOption;
import org.polypheny.db.catalog.logistic.IndexCategory;
import org.polypheny.db.catalog.logistic.IndexType;
import org.polypheny.db.catalog.logistic.NameGenerator;
import org.polypheny.db.catalog.logistic.PartitionType;
import org.polypheny.db.catalog.logistic.Pattern;
import org.polypheny.db.catalog.logistic.PlacementType;
import org.polypheny.db.catalog.snapshot.AllocSnapshot;
import org.polypheny.db.catalog.snapshot.LogicalRelSnapshot;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.monitoring.events.DdlEvent;
import org.polypheny.db.monitoring.events.MonitoringType;
import org.polypheny.db.monitoring.events.StatementEvent;
import org.polypheny.db.partition.PartitionManager;
import org.polypheny.db.partition.PartitionManagerFactory;
import org.polypheny.db.partition.properties.PartitionProperty;
import org.polypheny.db.partition.properties.TemperaturePartitionProperty;
import org.polypheny.db.partition.properties.TemperaturePartitionProperty.PartitionCostIndication;
import org.polypheny.db.partition.raw.RawTemperaturePartitionInformation;
import org.polypheny.db.processing.DataMigrator;
import org.polypheny.db.routing.RoutingManager;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.transaction.TransactionException;
import org.polypheny.db.type.ArrayType;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.VectorType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.util.Pair;
import org.polypheny.db.view.MaterializedViewManager;


@Slf4j
public class DdlManagerImpl extends DdlManager {

    public static final String UNPARTITIONED = "part0";
    private static final int POSTGRESQL_TEXT_VARCHAR_PRECISION = 10 * 1024 * 1024;
    private final Catalog catalog;


    public DdlManagerImpl( Catalog catalog ) {
        this.catalog = catalog;
    }


    private static String toPhysicalTableKey( String schemaName, String tableName ) {
        return (schemaName == null ? "" : normalizeIdentifier( schemaName )) + "." + normalizeIdentifier( tableName );
    }


    private static String normalizeIdentifier( String name ) {
        return name.toLowerCase( Locale.ROOT );
    }


    private static void checkValidType( ColumnTypeInformation type ) {
        // check arrays to be correctly typed
        if ( type.type() == PolyType.ARRAY && type.collectionType() == null ) {
            throw new GenericRuntimeException( "Array type must specify a collection type" );
        }
    }


    private static void checkIndexDependent( LogicalTable table, DataStore<?> store, LogicalRelSnapshot snapshot, AllocationColumn allocationColumn ) {
        // Check whether there are any indexes located on the storeId requiring this column
        for ( LogicalIndex index : snapshot.getIndexes( table.id, false ) ) {
            if ( index.location == store.getAdapterId() && index.key.fieldIds.contains( allocationColumn.columnId ) ) {
                throw new GenericRuntimeException( "The index with name %s depends on the columns %s", index.name, snapshot.getColumn( allocationColumn.columnId ).map( c -> c.name ).orElse( "null" ) );
            }
        }
    }


    @NotNull
    private static List<LogicalColumn> sortByPosition( List<LogicalColumn> columns ) {
        return columns.stream().sorted( Comparator.comparingInt( a -> a.position ) ).toList();
    }


    private void checkIfDdlPossible( EntityType entityType ) {
        if ( entityType == EntityType.SOURCE ) {
            throw new GenericRuntimeException( "Can not use DDLs on Sources" );
        }
    }


    private void checkIfTableModifiable( LogicalTable table ) {
        if ( table.synchronizedSourceEntityId != null ) {
            throw new GenericRuntimeException( "Unable to modify a read-only table." );
        }
    }


    private void checkViewDependencies( LogicalTable catalogTable ) {
        List<LogicalView> entities = catalog.getSnapshot().rel().getConnectedViews( catalogTable.id );
        if ( entities.isEmpty() ) {
            return;
        }
        throw new GenericRuntimeException( "Cannot alter table because of underlying views: %s ", String.join( ", ", entities.stream().map( view -> view.name ).toList() ) );

    }


    private LogicalColumn addDefaultValue( long namespaceId, PolyValue defaultValue, LogicalColumn column ) {
        if ( defaultValue != null ) {
            return catalog.getLogicalRel( namespaceId ).setDefaultValue( column.id, column.type, defaultValue );
        }
        return column;
    }


    protected DataStore<?> getDataStoreInstance( long storeId ) {
        Optional<Adapter<?>> optionalAdapter = AdapterManager.getInstance().getAdapter( storeId );
        if ( optionalAdapter.isEmpty() ) {
            throw new GenericRuntimeException( "Unknown storeId id: %i", storeId );
        }
        // Make sure it is a data storeId instance
        if ( optionalAdapter.get() instanceof DataStore<?> ds ) {
            return ds;
        } else if ( optionalAdapter.get() instanceof DataSource ) {
            throw new GenericRuntimeException( "Can not use DDLs on Sources" );
        } else {
            throw new GenericRuntimeException( "Unknown kind of adapter: %s", optionalAdapter.get().getClass().getName() );
        }
    }


    @Override
    public long createNamespace( String initialName, DataModel type, boolean ifNotExists, boolean replace, boolean hidden, Statement statement ) {
        String name = initialName.toLowerCase();
        // Check that name is not blocked
        if ( blockedNamespaceNames.contains( name ) ) {
            throw new GenericRuntimeException( String.format( "Namespace name %s is not allowed.", name ) );
        }

        // Check if there is already a namespace with this name
        Optional<LogicalNamespace> optionalNamespace = catalog.getSnapshot().getNamespace( name );
        if ( optionalNamespace.isPresent() ) {
            if ( ifNotExists ) {
                // It is ok that there is already a namespace with this name because "IF NOT EXISTS" was specified
                return optionalNamespace.get().id;
            } else if ( replace ) {
                throw new GenericRuntimeException( "Replacing namespace is not yet supported." );
            }
        }
        boolean caseSensitive = type == DataModel.RELATIONAL
                ? RuntimeConfig.RELATIONAL_NAMESPACE_DEFAULT_CASE_SENSITIVE.getBoolean() : type == DataModel.DOCUMENT
                ? RuntimeConfig.DOCUMENT_NAMESPACE_DEFAULT_CASE_SENSITIVE.getBoolean() :
                type == DataModel.GRAPH && RuntimeConfig.GRAPH_NAMESPACE_DEFAULT_CASE_SENSITIVE.getBoolean();

        if ( type == DataModel.GRAPH ) {
            return createGraph( name, true, null, false, false, hidden, caseSensitive, statement );
        }

        return catalog.createNamespace( name, type, caseSensitive, hidden );
    }


    @Override
    public void createStore( String uniqueName, String adapterName, AdapterType adapterType, Map<String, String> config, DeployMode mode ) {
        uniqueName = uniqueName.toLowerCase();
        AdapterManager.getInstance().addAdapter( catalog, adapterName, uniqueName, adapterType, mode, config );
    }


    @Override
    public void createSource( Transaction transaction, String uniqueName, String adapterName, long namespace, AdapterType adapterType, Map<String, String> config, DeployMode mode ) {
        uniqueName = uniqueName.toLowerCase();
        DataSource<?> adapter = (DataSource<?>) AdapterManager.getInstance().addAdapter( catalog, adapterName, uniqueName, adapterType, mode, config );
        namespace = adapter.getCurrentNamespace() == null ? namespace : adapter.getCurrentNamespace().getId(); // TODO: clean implementation. Sources should either create their own namespace or there should be default namespaces for different models.
        if ( adapter.supportsRelational() ) {
            createRelationalSource( transaction, adapter, namespace );
        }
        if ( adapter.supportsDocument() ) {
            long documentNamespace = ensureDocumentNamespace( uniqueName, namespace );
            createDocumentSource( adapter, documentNamespace );
        }
        if ( adapter.supportsGraph() ) {
            // TODO: implement graph source creation
            throw new IllegalArgumentException( "Adapters with native data model graph are not yet supported!" );
        }
        catalog.updateSnapshot();
    }


    private long ensureDocumentNamespace( String uniqueName, long namespaceId ) {
        return catalog.getSnapshot().getNamespace( namespaceId )
                .filter( namespace -> namespace.dataModel == DataModel.DOCUMENT )
                .map( namespace -> namespace.id )
                .orElseGet( () -> catalog.getSnapshot().getNamespace( uniqueName )
                        .filter( namespace -> namespace.dataModel == DataModel.DOCUMENT )
                        .map( namespace -> namespace.id )
                        .orElseGet( () -> catalog.createNamespace( uniqueName, DataModel.DOCUMENT, true, false ) ) );
    }


    private void createDocumentSource( DataSource<?> adapter, long namespace ) {
        List<ExportedDocument> exportedCollections;
        try {
            exportedCollections = adapter.asDocumentDataSource().getExportedCollections();
        } catch ( Exception e ) {
            AdapterManager.getInstance().removeAdapter( catalog, adapter.getAdapterId() );
            throw new GenericRuntimeException( "Could not deploy adapter", e );
        }

        for ( ExportedDocument exportedDocument : exportedCollections ) {
            createDocumentSourceCollection( adapter, namespace, exportedDocument );
        }
    }


    private void createDocumentSourceCollection( DataSource<?> adapter, long namespace, ExportedDocument exportedDocument ) {
        String documentName = getUniqueEntityName( namespace, exportedDocument.name(), ( ns, en ) -> catalog.getSnapshot().doc().getCollection( ns, en ) );
        LogicalCollection logicalCollection = catalog.getLogicalDoc( namespace ).addCollection( documentName, exportedDocument.type(), exportedDocument.isModifiable() );
        AllocationPartition partition = catalog.getAllocDoc( namespace ).addPartition( logicalCollection, PartitionType.NONE, null );
        AllocationPlacement placement = catalog.getAllocDoc( namespace ).addPlacement( logicalCollection, adapter.getAdapterId() );
        AllocationCollection allocationCollection = catalog.getAllocDoc( namespace ).addAllocation( logicalCollection, placement.getId(), partition.getId(), adapter.getAdapterId() );

        buildDocumentNamespace( namespace, logicalCollection, adapter );
        adapter.createCollection( null, logicalCollection, allocationCollection );
        // registers a default identity mapping after the adapter
        // registers the physical collection and before the catalog snapshot is refreshed.
        var mappingName = SchemaMappingManager.availableDefaultMappingName( catalog.getSchemaMappings().values(), adapter.getUniqueName(), exportedDocument.name() );
        catalog.addSchemaMapping( SchemaMappingManager.createMapping( mappingName, logicalCollection.id, DataModel.DOCUMENT, List.of() )
                .withSourceAllocation( allocationCollection.id ) );
        catalog.updateSnapshot();
    }


    private void createRelationalSource( Transaction transaction, DataSource<?> adapter, long namespace ) {
        Map<String, List<ExportedColumn>> exportedColumns;
        try {
            exportedColumns = adapter.asRelationalDataSource().getExportedColumns();
        } catch ( Exception e ) {
            AdapterManager.getInstance().removeAdapter( catalog, adapter.getAdapterId() );
            throw new GenericRuntimeException( "Could not deploy adapter", e );
        }
        Map<String, LogicalTable> createdTablesByPhysicalName = new HashMap<>();
        for ( Map.Entry<String, List<ExportedColumn>> entry : exportedColumns.entrySet() ) {
            if ( entry.getValue().isEmpty() ) {
                log.warn( "Skipping source table '{}' on source {} because no columns were exported", entry.getKey(), adapter.getUniqueName() );
                continue;
            }
            LogicalTable table = createRelationalSourceTable( transaction, adapter, namespace, entry.getKey(), entry.getValue() );
            createdTablesByPhysicalName.put( getExportedSourceTableIdentifier( entry ), table );
        }
        importInitialSourceForeignKeys( transaction.createStatement(), adapter, exportedColumns, createdTablesByPhysicalName );
    }


    /**
     * Immediately creates the logical table and its allocation metadata
     * It also schedules a commit action that later:
     * Calls adapter.createTable(...) to register the physical table metadata for the existing source.
     * Creates and registers its default mapping.
     */
    private LogicalTable createRelationalSourceTable( Transaction transaction, DataSource<?> adapter, long namespace, String exportedTableName, List<ExportedColumn> exportedColumns ) {
        String tableName = getUniqueEntityName( namespace, normalizeIdentifier( exportedTableName ), ( ns, en ) -> catalog.getSnapshot().rel().getTable( ns, en ) );

        String physicalSchema = exportedColumns.get( 0 ).physicalSchemaName();
        String physicalTable = exportedColumns.get( 0 ).physicalTableName();

        // Create logical table
        LogicalTable logical = catalog.getLogicalRel( namespace ).addTable( tableName, EntityType.SOURCE, !adapter.isDataReadOnly() );
        List<LogicalColumn> columns = new ArrayList<>();

        Pair<AllocationPartition, PartitionProperty> partitionProperty = createSinglePartition( logical.namespaceId, logical );

        AllocationPlacement placement = catalog.getAllocRel( namespace ).addPlacement( logical.id, namespace, adapter.adapterId );
        AllocationEntity allocation = catalog.getAllocRel( namespace ).addAllocation( adapter.getAdapterId(), placement.id, partitionProperty.left.id, logical.id );
        List<AllocationColumn> aColumns = new ArrayList<>();
        int colPos = 1;

        List<Long> pkIds = new ArrayList<>();
        Map<Long, String> sourcePhysicalColumnNames = new HashMap<>();
        for ( ExportedColumn exportedColumn : exportedColumns ) {
            LogicalColumn column = catalog.getLogicalRel( namespace ).addColumn(
                    exportedColumn.name(),
                    logical.id,
                    colPos++,
                    exportedColumn.type(),
                    exportedColumn.collectionsType(),
                    exportedColumn.length(),
                    exportedColumn.scale(),
                    exportedColumn.dimension(),
                    exportedColumn.cardinality(),
                    exportedColumn.nullable(),
                    exportedColumn.elementsNullable(),
                    Collation.getDefaultCollation() );

            AllocationColumn allocationColumn = catalog.getAllocRel( namespace ).addColumn(
                    placement.id,
                    logical.id,
                    column.id,
                    adapter.adapterId,
                    PlacementType.STATIC,
                    exportedColumn.physicalPosition() ); // Not a valid partitionGroupID --> placeholder

            columns.add( column );
            aColumns.add( allocationColumn );
            sourcePhysicalColumnNames.put( column.id, exportedColumn.physicalColumnName() );
            if ( exportedColumn.primary() ) {
                pkIds.add( column.id );
            }
        }

        buildRelationalNamespace( namespace, logical, adapter );

        transaction.attachCommitAction( () -> {
            // we can execute with initial logical and allocation data as this is a source and this will not change
            // register the physical table metadata for the existing source
            adapter.createTable( null, LogicalTableWrapper.of( logical, columns, pkIds ), AllocationTableWrapper.of( allocation.unwrapOrThrow( AllocationTable.class ), aColumns, physicalSchema, physicalTable, sourcePhysicalColumnNames ) );
            // Create and register default mapping
            synchronized ( catalog ) {
                String mappingName = SchemaMappingManager.availableDefaultMappingName( catalog.getSchemaMappings().values(), adapter.getUniqueName(), physicalTable );
                catalog.addSchemaMapping( SchemaMappingManager.createMapping( mappingName, logical.id, logical.dataModel, columns.stream().map( column -> column.id ).toList() ) );
            }
        } );
        catalog.updateSnapshot();
        return logical;
    }


    private Map<Long, List<String>> importInitialSourceForeignKeys(
            Statement statement,
            DataSource<?> adapter,
            Map<String, List<ExportedColumn>> exportedColumns,
            Map<String, LogicalTable> sourceTablesByPhysicalName ) {
        Snapshot snapshot = catalog.getSnapshot();
        Map<Long, List<String>> importedForeignKeys = new LinkedHashMap<>();

        for ( Map.Entry<String, List<ExportedColumn>> entry : exportedColumns.entrySet() ) {
            String tableIdentifier = getExportedSourceTableIdentifier( entry );
            LogicalTable table = sourceTablesByPhysicalName.get( tableIdentifier );
            if ( table == null || entry.getValue().isEmpty() ) {
                continue;
            }

            ExportedColumn firstColumn = entry.getValue().get( 0 );
            List<ExportedForeignKey> sourceForeignKeys = adapter.asRelationalDataSource()
                    .getExportedForeignKeysForTable( firstColumn.physicalSchemaName(), firstColumn.physicalTableName() );
            List<LogicalColumn> logicalColumns = sortByPosition( snapshot.rel().getColumns( table.id ) );
            List<ForeignKeySignature> sourceSignatures = getSourceForeignKeySignatures(
                    sourceForeignKeys,
                    logicalColumns,
                    snapshot,
                    sourceTablesByPhysicalName );

            for ( ForeignKeySignature sourceForeignKey : sourceSignatures ) {
                addForeignKeyForRefresh( table, sourceForeignKey, statement, catalog.getLogicalRel( table.namespaceId ) );
                importedForeignKeys.computeIfAbsent( table.id, ignored -> new ArrayList<>() )
                        .add( formatForeignKeySignature( sourceForeignKey, snapshot ) );
            }
        }

        return importedForeignKeys;
    }


    private String getUniqueEntityName( Long namespace, String name, BiFunction<Long, String, Optional<?>> retriever ) {
        if ( retriever.apply( namespace, name ).isEmpty() ) {
            return name;
        }
        int enumerator = 0;
        while ( retriever.apply( namespace, name + enumerator ).isPresent() ) {
            enumerator++;
        }
        return name + enumerator;
    }


    @Override
    public void dropAdapter( String name, Statement statement ) {
        name = name.replace( "'", "" );

        LogicalAdapter adapter = catalog.getSnapshot().getAdapter( name ).orElseThrow();
        if ( adapter.type == AdapterType.SOURCE ) {
            var snapshot = catalog.getSnapshot();
            var derived = snapshot.mappings().getMappings().stream().filter( SchemaMappingManager::isRelToDocumentMapping )
                    .filter( mapping -> SchemaMappingManager.sourceAllocations( snapshot, mapping ).stream().anyMatch( allocation -> allocation.adapterId == adapter.id ) ).toList();
            // Preflight every target before touching any foreign key, mapping, or source allocation.
            for ( var mapping : derived ) {
                var state = RelToDocumentMappingState.load( catalog, mapping.id() );
                state.validateRemoval( state.revision() );
            }
            if ( !derived.isEmpty() ) {
                statement.getQueryProcessor().lock( statement );
                for ( var allocation : snapshot.alloc().getEntitiesOnAdapter( adapter.id ).orElse( List.of() ) ) {
                    if ( allocation.dataModel == DataModel.RELATIONAL && snapshot.alloc().getFromLogical( allocation.logicalId ).stream()
                            .noneMatch( other -> other.adapterId != adapter.id ) ) {
                        checkViewDependencies( snapshot.rel().getTable( allocation.logicalId ).orElseThrow() );
                    } else if ( allocation.dataModel == DataModel.DOCUMENT ) {
                        var dependencies = SchemaMappingManager.documentDependencies( snapshot, allocation.logicalId );
                        if ( !dependencies.isEmpty() ) {
                            throw MappingError.Conflict.removalBlocked( adapter.uniqueName, "Dependent objects use a source collection.", dependencies );
                        }
                    }
                }
                runMappingChange( statement, () -> {
                    derived.forEach( mapping -> catalog.getSnapshot().doc().getCollection( mapping.targetEntityId() ).ifPresent( this::removeRelToDocumentMappingTarget ) );
                    dropAdapterContents( adapter, statement );
                    catalog.updateSnapshot();
                } );
                return;
            }
        }
        dropAdapterContents( adapter, statement );
    }


    private void dropAdapterContents( LogicalAdapter adapter, Statement statement ) {
        if ( adapter.type == AdapterType.SOURCE ) {
            Snapshot snapshot = catalog.getSnapshot();
            List<AllocationEntity> allocations = snapshot.alloc().getEntitiesOnAdapter( adapter.id ).orElse( List.of() );
            Set<Long> droppedForeignKeys = new HashSet<>();
            for ( AllocationEntity allocation : allocations ) {
                if ( allocation.unwrap( AllocationTable.class ).isEmpty() ) {
                    continue;
                }
                LogicalTable table = snapshot.rel().getTable( allocation.logicalId ).orElse( null );
                if ( table == null ) {
                    continue;
                }
                // Check if the logical table will survive the adapter removal:
                // if more than one mapping points to the table
                // and at least one allocation belongs to a different adapter
                // then skip foreign-key cleanup for that table
                boolean sharedTargetSurvives = table.entityType == EntityType.SOURCE
                        && snapshot.mappings().getMappingsForLogicalEntity( table.id ).size() > 1
                        && snapshot.alloc().getFromLogical( table.id ).stream().anyMatch( other -> other.adapterId != adapter.id );
                if ( sharedTargetSurvives ) {
                    continue;
                }
                List<LogicalForeignKey> foreignKeys = new ArrayList<>( snapshot.rel().getForeignKeys( table.id ) );
                foreignKeys.addAll( snapshot.rel().getExportedKeys( table.id ) );
                for ( LogicalForeignKey foreignKey : foreignKeys ) {
                    if ( droppedForeignKeys.add( foreignKey.id ) ) {
                        deleteForeignKeyForRefresh( table, foreignKey, snapshot.rel(), catalog.getLogicalRel( foreignKey.namespaceId ) );
                    }
                }
            }

            for ( AllocationEntity allocation : allocations ) {
                if ( catalog.getSnapshot().alloc().getFromLogical( allocation.logicalId ).isEmpty() ) {
                    continue;
                }
                if ( allocation.unwrap( AllocationCollection.class ).isPresent() ) {
                    var current = catalog.getSnapshot();
                    var collection = current.doc().getCollection( allocation.logicalId ).orElseThrow();
                    removeDocumentSource( collection, allocation, statement );
                    continue;
                }
                if ( allocation.unwrap( AllocationTable.class ).isPresent() ) {
                    LogicalTable table = catalog.getSnapshot().rel().getTable( allocation.logicalId ).orElseThrow();
                    removeRelSource( table, allocation, statement );
                }
            }
        }
        if ( adapter.type == AdapterType.STORE ) {
            dropSynchronizedSourceMaterializationsOnStore( adapter.id, statement );
        }
        // removes the adapter’s own document namespace if it’s empty
        if ( adapter.type == AdapterType.SOURCE ) {
            catalog.getSnapshot().getNamespace( adapter.uniqueName )
                    .filter( namespace -> namespace.dataModel == DataModel.DOCUMENT )
                    .filter( namespace -> catalog.getSnapshot().doc().getCollections( namespace.id, null ).isEmpty() )
                    .ifPresent( namespace -> catalog.dropNamespace( namespace.id ) );
        }
        AdapterManager.getInstance().removeAdapter( catalog, adapter.id );
    }


    private void dropSynchronizedSourceMaterializationsOnStore( long adapterId, Statement statement ) {
        Snapshot snapshot = catalog.getSnapshot();

        List<LogicalTable> synchronizedTables = snapshot.rel().getTables( null, (Pattern) null ).stream()
                .filter( table -> table.synchronizedSourceEntityId != null )
                .filter( table -> isPlacedOnlyOnAdapter( table.id, adapterId, snapshot ) )
                .toList();
        for ( LogicalTable table : synchronizedTables ) {
            dropRemovedSourceTable( table, statement );
        }

        List<LogicalCollection> synchronizedCollections = snapshot.doc().getCollections( null, null ).stream()
                .filter( collection -> collection.synchronizedSourceEntityId != null )
                .filter( collection -> isPlacedOnlyOnAdapter( collection.id, adapterId, snapshot ) )
                .toList();
        for ( LogicalCollection collection : synchronizedCollections ) {
            dropRemovedSourceCollection( collection, statement );
        }
    }


    private boolean isPlacedOnlyOnAdapter( long logicalId, long adapterId, Snapshot snapshot ) {
        List<AllocationEntity> allocations = snapshot.alloc().getFromLogical( logicalId );
        return !allocations.isEmpty() && allocations.stream().allMatch( allocation -> allocation.adapterId == adapterId );
    }


    @Override
    public void renameNamespace( String newName, String currentName ) {
        newName = newName.toLowerCase();
        Optional<LogicalNamespace> optionalNamespace = catalog.getSnapshot().getNamespace( newName );
        if ( optionalNamespace.isPresent() ) {
            throw new GenericRuntimeException( "There is already a namespace with this name!" );
        }
        LogicalNamespace logicalNamespace = catalog.getSnapshot().getNamespace( currentName ).orElseThrow();
        catalog.renameNamespace( logicalNamespace.id, newName );
    }


    /**
     * Adds a column to a source table based on a physical column name from the underlying data source.
     * <p>
     * This method performs a metadata-only update in the Polypheny catalog and does not trigger a rebuild of the physical table.
     *
     * @param table the table
     * @param columnPhysicalName the physical name of the new column
     * @param columnLogicalName the name of the new column
     * @param beforeColumnName the name of the column before the column which is inserted; can be null
     * @param afterColumnName the name of the column after the column, which is inserted; can be null
     * @param defaultValue the default value of the inserted column
     * @param statement used to execute the operation
     */
    @Override
    public void addColumnToSourceTable( LogicalTable table, String columnPhysicalName, String columnLogicalName, String beforeColumnName, String afterColumnName, PolyValue defaultValue, Statement statement ) {

        validateSourceColumnDoesNotExist( table, columnLogicalName, catalog.getSnapshot().rel().getColumns( table.id ) );

        LogicalColumn beforeColumn;
        beforeColumn = beforeColumnName == null ? null : catalog.getSnapshot().rel().getColumn( table.id, beforeColumnName ).orElseThrow();
        LogicalColumn afterColumn;
        afterColumn = afterColumnName == null ? null : catalog.getSnapshot().rel().getColumn( table.id, afterColumnName ).orElseThrow();

        if ( table.entityType != EntityType.SOURCE ) {
            throw new GenericRuntimeException( "Illegal operation on table of type %s", table.entityType );
        }
        List<AllocationEntity> allocs = catalog.getSnapshot().alloc().getFromLogical( table.id );

        if ( allocs.size() != 1 ) {
            throw new GenericRuntimeException( "The table has an unexpected number of placements!" );
        }

        AllocationEntity allocation = allocs.get( 0 );

        DataSource<?> dataSource = AdapterManager.getInstance().getSource( allocation.adapterId ).orElseThrow();
        List<ExportedColumn> exportedColumns = dataSource.asRelationalDataSource().getExportedColumns().get( table.name );

        if ( exportedColumns == null ) {
            throw new GenericRuntimeException(
                    "Could not fetch exported columns for source table %s",
                    table.name
            );
        }

        ExportedColumn exportedColumn = exportedColumns.stream()
                .filter( ec -> ec.physicalColumnName().equalsIgnoreCase( columnPhysicalName ) )
                .findAny()
                .orElseThrow( () -> new GenericRuntimeException( "Invalid physical column name '%s'", columnPhysicalName ) );

        int position = updateAdjacentPositions( table, beforeColumn, afterColumn );

        addSourceColumnToCatalog(
                table,
                exportedColumn,
                columnLogicalName,
                defaultValue,
                allocation,
                position,
                catalog.getSnapshot().alloc().getColumns( allocation.placementId ).size()
        );

        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public SourceRefreshDetails refreshSelectedSourcesWithDetails( List<Long> sourceIds, Statement statement ) {
        Snapshot snapshot = catalog.getSnapshot();
        List<SourceRefreshSummary> summaries = new ArrayList<>();

        for ( Long sourceId : sourceIds ) {
            summaries.addAll( synchronizeSourceTables( sourceId, statement, snapshot ) );
            summaries.addAll( synchronizeSourceCollections( sourceId, statement, snapshot ) );
        }

        Snapshot postDetectionSnapshot = catalog.getSnapshot();

        List<LogicalTable> sourceTables = snapshot.rel().getTables( null, (Pattern) null ).stream()
                .filter( table -> table.entityType == EntityType.SOURCE )
                .filter( table -> snapshot.alloc().getFromLogical( table.id ).stream().anyMatch( alloc -> sourceIds.contains( alloc.adapterId ) ) )
                .filter( table -> postDetectionSnapshot.rel().getTable( table.id ).isPresent() )
                .filter( table -> !isSynchronizedMaterializedSource( table, postDetectionSnapshot ) )
                .toList();

        List<LogicalCollection> sourceCollections = snapshot.doc().getCollections( null, null ).stream()
                .filter( collection -> collection.entityType == EntityType.SOURCE )
                .filter( collection -> SchemaMappingManager.relToDocumentMapping( snapshot, collection.id ).isEmpty() )
                .filter( collection -> snapshot.alloc().getFromLogical( collection.id ).stream().anyMatch( alloc -> sourceIds.contains( alloc.adapterId ) ) )
                .filter( collection -> postDetectionSnapshot.doc().getCollection( collection.id ).isPresent() )
                .filter( collection -> !isSynchronizedMaterializedSource( collection, postDetectionSnapshot ) )
                .toList();

        List<String> refreshedSources = new ArrayList<>( sourceTables.stream().map( table -> table.name ).toList() );
        refreshedSources.addAll( sourceCollections.stream().map( collection -> collection.name ).toList() );

        for ( LogicalTable sourceTable : sourceTables ) {
            List<String> changeDescriptions = refreshSourceSchemaIfNeeded( sourceTable.id, statement );
            if ( !changeDescriptions.isEmpty() ) {
                summaries.add( new SourceRefreshSummary(
                        getSourceNameForEntity( sourceTable.id, postDetectionSnapshot ),
                        sourceTable.name,
                        DataModel.RELATIONAL,
                        changeDescriptions ) );
            }
        }

        return new SourceRefreshDetails( refreshedSources, summaries );
    }


    private List<SourceRefreshSummary> synchronizeSourceTables( Long sourceId, Statement statement, Snapshot snapshot ) {
        SourceTableDiscovery discovery = buildSourceTableDiscovery( sourceId, snapshot );
        if ( discovery == null ) {
            return List.of();
        }
        List<SourceRefreshSummary> summaries = new ArrayList<>();
        String sourceName = discovery.sourceAdapter().getUniqueName();

        List<Map.Entry<String, LogicalTable>> removedTables = discovery.knownTablesByIdentifier().entrySet().stream()
                .filter( entry -> !discovery.exportedTablesByIdentifier().containsKey( entry.getKey() ) )
                .filter( entry -> !isSynchronizedMaterializedSource( entry.getValue(), snapshot ) )
                .sorted( Comparator.comparing( Map.Entry::getKey ) )
                .toList();

        for ( Map.Entry<String, LogicalTable> removedTable : removedTables ) {
            dropRemovedSourceTable( removedTable.getValue(), statement );
            summaries.add( new SourceRefreshSummary( sourceName, removedTable.getValue().name, DataModel.RELATIONAL, List.of( "Removed source table" ) ) );
        }

        long namespaceId = getSourceNamespaceId( sourceId, discovery.sourceAdapter(), snapshot );

        Map<String, LogicalTable> sourceTablesByPhysicalName = new HashMap<>( discovery.knownTablesByIdentifier() );
        Map<String, List<ExportedColumn>> addedExportedColumns = new LinkedHashMap<>();
        Map<Long, String> addedTableNames = new LinkedHashMap<>();

        for ( Map.Entry<String, Map.Entry<String, List<ExportedColumn>>> addedTable : discovery.exportedTablesByIdentifier().entrySet() ) {
            if ( discovery.knownTablesByIdentifier().containsKey( addedTable.getKey() ) ) {
                continue;
            }
            Map.Entry<String, List<ExportedColumn>> exportedTable = addedTable.getValue();
            if ( exportedTable.getValue().isEmpty() ) {
                log.warn( "Skipping newly detected source table '{}' on source {} because no columns were exported", exportedTable.getKey(), discovery.sourceAdapter().getUniqueName() );
                summaries.add( new SourceRefreshSummary( sourceName, exportedTable.getKey(), DataModel.RELATIONAL, List.of( "Skipped source table because no columns were exported" ) ) );
                continue;
            }
            LogicalTable createdTable = createRelationalSourceTable( statement.getTransaction(), discovery.sourceAdapter(), namespaceId, exportedTable.getKey(), exportedTable.getValue() );
            sourceTablesByPhysicalName.put( addedTable.getKey(), createdTable );
            addedExportedColumns.put( exportedTable.getKey(), exportedTable.getValue() );
            addedTableNames.put( createdTable.id, exportedTable.getKey() );
        }
        Map<Long, List<String>> importedForeignKeys = importInitialSourceForeignKeys( statement, discovery.sourceAdapter(), addedExportedColumns, sourceTablesByPhysicalName );
        for ( Map.Entry<Long, String> addedTable : addedTableNames.entrySet() ) {
            List<String> changeDescriptions = new ArrayList<>();
            changeDescriptions.add( "Added source table" );
            List<String> primaryKeyColumns = addedExportedColumns.getOrDefault( addedTable.getValue(), List.of() ).stream()
                    .filter( ExportedColumn::primary )
                    .map( ExportedColumn::physicalColumnName )
                    .toList();
            if ( !primaryKeyColumns.isEmpty() ) {
                changeDescriptions.add( "Added source primary key: " + joinNames( primaryKeyColumns ) );
            }
            List<String> foreignKeys = importedForeignKeys.getOrDefault( addedTable.getKey(), List.of() );
            if ( !foreignKeys.isEmpty() ) {
                changeDescriptions.add( "Added foreign keys: " + joinNames( foreignKeys ) );
            }
            summaries.add( new SourceRefreshSummary( sourceName, addedTable.getValue(), DataModel.RELATIONAL, changeDescriptions ) );
        }
        return summaries;
    }


    private List<SourceRefreshSummary> synchronizeSourceCollections( Long sourceId, Statement statement, Snapshot snapshot ) {
        SourceCollectionDiscovery discovery = buildSourceCollectionDiscovery( sourceId, snapshot );
        if ( discovery == null ) {
            return List.of();
        }
        List<SourceRefreshSummary> summaries = new ArrayList<>();
        String sourceName = discovery.sourceAdapter().getUniqueName();

        var removedCollections = snapshot.doc().getCollections( null, null ).stream()
                .filter( collection -> collection.entityType == EntityType.SOURCE )
                .filter( collection -> SchemaMappingManager.relToDocumentMapping( snapshot, collection.id ).isEmpty() )
                .filter( collection -> !isSynchronizedMaterializedSource( collection, snapshot ) )
                .sorted( Comparator.comparing( LogicalCollection::getName ) )
                .flatMap( collection -> snapshot.alloc().getFromLogical( collection.id ).stream()
                        .filter( allocation -> allocation.adapterId == sourceId )
                        .filter( allocation -> !discovery.exportedCollectionsByIdentifier().containsKey( getSourceCollectionIdentifier( collection, allocation ) ) )
                        .map( allocation -> Map.entry( collection, allocation ) ) )
                .toList();

        for ( var removed : removedCollections ) {
            var collection = removed.getKey();
            removeDocumentSource( collection, removed.getValue(), statement );
            boolean survives = catalog.getSnapshot().doc().getCollection( collection.id ).isPresent();
            summaries.add( new SourceRefreshSummary( sourceName, collection.name, DataModel.DOCUMENT,
                    List.of( survives ? "Removed source mapping from collection" : "Removed source collection" ) ) );
        }

        long namespaceId = getDocumentSourceNamespaceId( sourceId, discovery.sourceAdapter(), snapshot );

        List<ExportedDocument> addedCollections = discovery.exportedCollectionsByIdentifier().entrySet().stream()
                .filter( entry -> !discovery.knownCollectionsByIdentifier().containsKey( entry.getKey() ) )
                .map( Map.Entry::getValue )
                .sorted( Comparator.comparing( ExportedDocument::name ) )
                .toList();

        if ( !addedCollections.isEmpty() ) {
            for ( ExportedDocument addedCollection : addedCollections ) {
                createDocumentSourceCollection( discovery.sourceAdapter(), namespaceId, addedCollection );
                summaries.add( new SourceRefreshSummary( sourceName, addedCollection.name(), DataModel.DOCUMENT, List.of( "Added source collection" ) ) );
            }
        }
        return summaries;
    }


    private boolean isSynchronizedMaterializedSource( LogicalTable table, Snapshot snapshot ) {
        return table.entityType == EntityType.SOURCE
                && snapshot.rel().getTables( null, (Pattern) null ).stream()
                .anyMatch( candidate -> Objects.equals( candidate.synchronizedSourceEntityId, table.id ) );
    }


    private boolean isSynchronizedMaterializedSource( LogicalCollection collection, Snapshot snapshot ) {
        return collection.entityType == EntityType.SOURCE
                && snapshot.doc().getCollections( null, null ).stream()
                .anyMatch( candidate -> Objects.equals( candidate.synchronizedSourceEntityId, collection.id ) );
    }


    private String getSourceNameForEntity( long entityId, Snapshot snapshot ) {
        return snapshot.alloc().getFromLogical( entityId ).stream()
                .findFirst()
                .flatMap( allocation -> snapshot.getAdapter( allocation.adapterId ) )
                .map( adapter -> adapter.uniqueName )
                .orElse( String.valueOf( entityId ) );
    }


    private boolean supportsDynamicSourceTableDiscovery( DataSource<?> sourceAdapter ) {
        return sourceAdapter.asRelationalDataSource().supportsDynamicTableDiscovery();
    }


    private boolean supportsDynamicSourceCollectionDiscovery( DataSource<?> sourceAdapter ) {
        return sourceAdapter.asDocumentDataSource().supportsDynamicCollectionDiscovery();
    }


    private SourceTableDiscovery buildSourceTableDiscovery( Long sourceId, Snapshot snapshot ) {
        DataSource<?> sourceAdapter = AdapterManager.getInstance().getSource( sourceId ).orElse( null );
        if ( sourceAdapter == null || !sourceAdapter.supportsRelational() || !supportsDynamicSourceTableDiscovery( sourceAdapter ) ) {
            return null;
        }

        Map<String, LogicalTable> knownTablesByIdentifier = getKnownSourceTablesByIdentifier( sourceId, snapshot );
        Map<String, Map.Entry<String, List<ExportedColumn>>> exportedTablesByIdentifier = sourceAdapter.asRelationalDataSource().getExportedColumnsFresh().entrySet().stream()
                .map( entry -> {
                    String identifier = getExportedSourceTableIdentifier( entry );
                    if ( identifier == null ) {
                        return null;
                    }
                    return Map.entry( identifier, entry );
                } )
                .filter( Objects::nonNull )
                .collect( Collectors.toMap( Map.Entry::getKey, Map.Entry::getValue, ( left, right ) -> left, LinkedHashMap::new ) );

        return new SourceTableDiscovery( sourceAdapter, knownTablesByIdentifier, exportedTablesByIdentifier );
    }


    private SourceCollectionDiscovery buildSourceCollectionDiscovery( Long sourceId, Snapshot snapshot ) {
        DataSource<?> sourceAdapter = AdapterManager.getInstance().getSource( sourceId ).orElse( null );
        if ( sourceAdapter == null || !sourceAdapter.supportsDocument() || !supportsDynamicSourceCollectionDiscovery( sourceAdapter ) ) {
            return null;
        }

        Map<String, LogicalCollection> knownCollectionsByIdentifier = getKnownSourceCollectionsByIdentifier( sourceId, snapshot );
        Map<String, ExportedDocument> exportedCollectionsByIdentifier = sourceAdapter.asDocumentDataSource().getExportedCollections().stream()
                .map( exportedDocument -> Map.entry( formatSourceCollectionIdentifier( exportedDocument.name() ), exportedDocument ) )
                .filter( entry -> entry.getKey() != null )
                .collect( Collectors.toMap( Map.Entry::getKey, Map.Entry::getValue, ( left, right ) -> left, LinkedHashMap::new ) );

        return new SourceCollectionDiscovery( sourceAdapter, knownCollectionsByIdentifier, exportedCollectionsByIdentifier );
    }


    private List<String> buildSourceSchemaChangeDescriptions(
            LogicalTable table,
            List<LogicalColumn> currentLogicalColumns,
            List<ExportedForeignKey> sourceForeignKeys,
            List<ExportedColumn> missingColumns,
            List<LogicalColumn> droppedColumns,
            List<String> changedTypeColumnNames,
            List<String> changedNullabilityDescriptions,
            boolean hasReorderedColumns,
            String primaryKeyChange,
            Snapshot snapshot,
            AdapterCatalog sourceAdapterCatalog,
            long sourceAdapterId,
            boolean includeForeignKeys ) {
        List<String> changeDescriptions = new ArrayList<>();

        if ( !missingColumns.isEmpty() ) {
            changeDescriptions.add( "Added columns: " + joinNames( missingColumns.stream().map( ExportedColumn::physicalColumnName ).toList() ) );
        }
        if ( !droppedColumns.isEmpty() ) {
            changeDescriptions.add( "Removed columns: " + joinNames( droppedColumns.stream().map( LogicalColumn::getName ).toList() ) );
        }
        if ( !changedTypeColumnNames.isEmpty() ) {
            changeDescriptions.add( "Changed column types: " + joinNames( changedTypeColumnNames ) );
        }
        if ( !changedNullabilityDescriptions.isEmpty() ) {
            changeDescriptions.add( "Changed column nullability: " + String.join( ", ", changedNullabilityDescriptions ) );
        }
        if ( hasReorderedColumns ) {
            changeDescriptions.add( "Changed column order" );
        }
        if ( primaryKeyChange != null ) {
            changeDescriptions.add( primaryKeyChange );
        }
        if ( includeForeignKeys ) {
            changeDescriptions.addAll( buildForeignKeyChangeDescriptions( table, sourceForeignKeys, currentLogicalColumns, snapshot, sourceAdapterCatalog, sourceAdapterId ) );
        }

        return changeDescriptions;
    }


    private Map<String, LogicalTable> getKnownSourceTablesByIdentifier( Long sourceId, Snapshot snapshot ) {
        return snapshot.rel().getTables( null, (Pattern) null ).stream()
                .filter( table -> table.entityType == EntityType.SOURCE )
                .filter( table -> snapshot.alloc().getFromLogical( table.id ).stream().anyMatch( alloc -> alloc.adapterId == sourceId ) )
                .map( table -> {
                    String identifier = getKnownSourceTableIdentifier( table, snapshot );
                    return identifier == null ? null : Map.entry( identifier, table );
                } )
                .filter( Objects::nonNull )
                .collect( Collectors.toMap( Map.Entry::getKey, Map.Entry::getValue, ( left, right ) -> left, LinkedHashMap::new ) );
    }


    private Map<String, LogicalCollection> getKnownSourceCollectionsByIdentifier( Long sourceId, Snapshot snapshot ) {
        return snapshot.doc().getCollections( null, null ).stream()
                .filter( collection -> collection.entityType == EntityType.SOURCE )
                .filter( collection -> SchemaMappingManager.relToDocumentMapping( snapshot, collection.id ).isEmpty() )
                .flatMap( collection -> snapshot.alloc().getFromLogical( collection.id ).stream()
                        .filter( allocation -> allocation.adapterId == sourceId )
                        .map( allocation -> Map.entry( getSourceCollectionIdentifier( collection, allocation ), collection ) ) )
                .collect( Collectors.toMap( Map.Entry::getKey, Map.Entry::getValue, ( left, right ) -> left, LinkedHashMap::new ) );
    }


    private String getKnownSourceTableIdentifier( LogicalTable table, Snapshot snapshot ) {
        List<AllocationEntity> allocations = snapshot.alloc().getFromLogical( table.id );
        if ( allocations.isEmpty() ) {
            return null;
        }

        AllocationEntity allocation = allocations.get( 0 );
        Optional<AdapterCatalog> adapterCatalog = catalog.getAdapterCatalog( allocation.adapterId );
        if ( adapterCatalog.isEmpty() ) {
            return null;
        }

        List<PhysicalEntity> physicalEntities = adapterCatalog.get().getPhysicalsFromAllocs( allocation.id );
        if ( physicalEntities == null ) {
            return null;
        }

        Optional<PhysicalEntity> physicalEntity = physicalEntities.stream().findFirst();
        if ( physicalEntity.isEmpty() ) {
            return null;
        }

        PhysicalTable physicalTable = physicalEntity.get().unwrapOrThrow( PhysicalTable.class );
        return formatSourceTableIdentifier( physicalTable.namespaceName, physicalTable.name );
    }


    private String getSourceCollectionIdentifier( LogicalCollection collection, AllocationEntity allocation ) {
        return catalog.getAdapterCatalog( allocation.adapterId )
                .flatMap( adapter -> adapter.getPhysicalsFromAllocs( allocation.id ).stream().findFirst() )
                .map( physical -> formatSourceCollectionIdentifier( physical.name ) )
                .orElseGet( () -> formatSourceCollectionIdentifier( collection.name ) );
    }


    private long getSourceNamespaceId( Long sourceId, DataSource<?> sourceAdapter, Snapshot snapshot ) {
        Optional<Long> namespaceId = snapshot.rel().getTables( null, (Pattern) null ).stream()
                .filter( table -> table.entityType == EntityType.SOURCE )
                .filter( table -> snapshot.alloc().getFromLogical( table.id ).stream().anyMatch( alloc -> alloc.adapterId == sourceId ) )
                .map( table -> table.namespaceId )
                .findFirst();

        if ( namespaceId.isPresent() ) {
            return namespaceId.get();
        }

        if ( sourceAdapter.getCurrentNamespace() != null ) {
            return sourceAdapter.getCurrentNamespace().id;
        }

        throw new GenericRuntimeException( "Could not determine namespace for source %s", sourceId );
    }


    private long getDocumentSourceNamespaceId( Long sourceId, DataSource<?> sourceAdapter, Snapshot snapshot ) {
        Optional<Long> namespaceId = snapshot.doc().getCollections( null, null ).stream()
                .filter( collection -> collection.entityType == EntityType.SOURCE )
                .filter( collection -> snapshot.alloc().getFromLogical( collection.id ).stream().anyMatch( alloc -> alloc.adapterId == sourceId ) )
                .map( collection -> collection.namespaceId )
                .findFirst();

        if ( namespaceId.isPresent() ) {
            return namespaceId.get();
        }

        if ( sourceAdapter.getCurrentNamespace() != null ) {
            return sourceAdapter.getCurrentNamespace().id;
        }

        throw new GenericRuntimeException( "Could not determine namespace for source %s", sourceId );
    }


    private String getExportedSourceTableIdentifier( Map.Entry<String, List<ExportedColumn>> entry ) {
        if ( entry.getValue().isEmpty() ) {
            return formatSourceTableIdentifier( null, entry.getKey() );
        }

        ExportedColumn column = entry.getValue().get( 0 );
        return formatSourceTableIdentifier( column.physicalSchemaName(), column.physicalTableName() );
    }


    private String formatSourceTableIdentifier( String schemaName, String tableName ) {
        if ( tableName == null || tableName.isBlank() ) {
            return null;
        }

        String normalizedTable = normalizeIdentifier( tableName );
        if ( schemaName == null || schemaName.isBlank() ) {
            return normalizedTable;
        }

        return normalizeIdentifier( schemaName ) + "." + normalizedTable;
    }


    private String formatSourceCollectionIdentifier( String collectionName ) {
        if ( collectionName == null || collectionName.isBlank() ) {
            return null;
        }

        return normalizeIdentifier( collectionName );
    }


    /**
     * Refreshes the schema of a source table if it is out of sync with the underlying data source.
     *
     * @param entityId the logical table id
     * @param statement the statement used to execute the DDL operations
     */
    @Override
    public List<String> refreshSourceSchemaIfNeeded( long entityId, Statement statement ) {
        Snapshot snapshot = catalog.getSnapshot();
        LogicalTable logicalTable = snapshot.rel().getTable( entityId ).orElseThrow();

        if ( logicalTable.entityType != EntityType.SOURCE ) {
            return List.of();
        }

        List<AllocationEntity> allocs = snapshot.alloc().getFromLogical( logicalTable.id );
        // Handle mappings
        // Preserve the target schema for multiple allocations, explicitly bound mappings, or conversion rules.
        List<SchemaMapping> mappings = snapshot.mappings().getMappingsForLogicalEntity( logicalTable.id );
        if ( allocs.size() > 1 || mappings.stream().anyMatch( SchemaMappingManager::preservesTargetSchemaOnRefresh )
                || hasBorrowedSourceAliases( allocs, snapshot ) ) {
            return refreshMappedSources( logicalTable.name, allocs, mappings, statement, snapshot );
        }
        if ( allocs.size() != 1 ) {
            throw new GenericRuntimeException(
                    "Expected exactly one placement for table '" + logicalTable.name + "', but found " + allocs.size()
            );
        }

        AllocationEntity sourceAllocation = allocs.get( 0 );
        SourceSchemaRefreshPlan refreshPlan = buildSourceSchemaRefreshPlan( logicalTable, sourceAllocation, snapshot );

        if ( refreshPlan.unsupported() ) {
            return List.of();
        }

        if ( refreshPlan.sourceEntityDeleted() ) {
            dropRemovedSourceTable( logicalTable, statement );
            return List.of( sourceTableDeletedMessage( logicalTable, snapshot ) );
        }

        if ( refreshPlan.orderedSourceColumns().isEmpty() ) {
            return List.of();
        }
        if ( !SchemaMappingManager.sourceAllocationDependents( snapshot, sourceAllocation.id ).isEmpty() ) {
            validateRelToDocumentSourceRefresh( sourceAllocation,
                    buildRefreshedMappedTable( sourceAllocation, sourceAllocation.logicalId,
                            getMappedPhysicalTable( sourceAllocation, -1 ), refreshPlan.orderedSourceColumns() ), snapshot );
        }

        if ( !refreshPlan.hasChanges() ) {
            refreshUnchangedSourcePhysicalMetadata( refreshPlan );
            catalog.updateSnapshot();
            statement.getQueryProcessor().resetCaches();
            return refreshPlan.changeDescriptions();
        }

        applySourceSchemaRefreshPlan( refreshPlan, statement );
        catalog.updateSnapshot();
        statement.getQueryProcessor().resetCaches();

        return refreshPlan.changeDescriptions();
    }


    /**
     * Handles the automatic refresh before querying a target with explicitly bound or converted sources.
     * The function:
     * - Handles multiple source allocations.
     * - Preserves the shared target schema and mapping rules.
     * - Refreshes compatible physical metadata changes.
     * - Rejects missing or incompatible sources without altering the target.
     */
    private List<String> refreshMappedSources( String targetName, List<AllocationEntity> allocations, List<SchemaMapping> mappings, Statement statement, Snapshot snapshot ) {
        Map<Long, SchemaMapping> mappingsByAllocation = indexMappingsByAllocation( allocations, mappings );
        List<MappedSourceRefresh> refreshes = new ArrayList<>();
        // Validate every mapping before replacing physical metadata; the shared target stays unchanged.
        for ( AllocationEntity allocation : allocations ) {
            SchemaMapping mapping = mappingsByAllocation.get( allocation.id );
            if ( mapping == null ) {
                throw MappingError.Missing.allocationMapping( allocation.id, targetName );
            }
            relationalMappedSourceRefresh( targetName, allocation, mapping, snapshot ).ifPresent( refreshes::add );
        }
        if ( refreshes.isEmpty() ) {
            return List.of();
        }

        List<String> changes = new ArrayList<>();
        for ( MappedSourceRefresh refresh : refreshes ) {
            try {
                refresh.apply().accept( statement );
            } catch ( RuntimeException e ) {
                if ( MappingException.findCause( e ).isPresent() ) {
                    throw e;
                }
                throw MappingError.Operation.refreshFailed( targetName, e );
            }
            changes.add( refresh.description() );
        }
        catalog.updateSnapshot();
        statement.getQueryProcessor().resetCaches();
        return changes;
    }


    private Map<Long, SchemaMapping> indexMappingsByAllocation( List<AllocationEntity> allocations, List<SchemaMapping> mappings ) {
        Map<Long, SchemaMapping> byAllocation = new HashMap<>();
        for ( SchemaMapping mapping : mappings ) {
            Long allocationId = mapping.sourceAllocationId();
            if ( allocationId == null && allocations.size() == 1 ) {
                allocationId = allocations.get( 0 ).id;
            }
            if ( allocationId != null ) {
                byAllocation.putIfAbsent( allocationId, mapping );
            }
        }
        return byAllocation;
    }


    private boolean hasBorrowedSourceAliases( List<AllocationEntity> allocations, Snapshot snapshot ) {
        return allocations.stream().filter( allocation -> !SchemaMappingManager.sourceAllocationDependents( snapshot, allocation.id ).isEmpty() )
                .flatMap( allocation -> getMappedPhysicalTable( allocation, -1 ).columns.stream() )
                .anyMatch( column -> snapshot.rel().getColumn( column.id ).filter( logical -> !logical.name.equals( column.name ) ).isPresent() );
    }


    private Optional<MappedSourceRefresh> relationalMappedSourceRefresh( String targetName, AllocationEntity allocation, SchemaMapping mapping, Snapshot snapshot ) {
        DataSource<?> source = AdapterManager.getInstance().getSource( allocation.adapterId )
                .orElseThrow( () -> MappingError.Missing.adapter( allocation.adapterId ) );
        if ( !source.supportsRelational() || !supportsDynamicSourceTableDiscovery( source ) ) {
            return Optional.empty();
        }

        PhysicalTable physical = getMappedPhysicalTable( allocation, mapping.id() );
        List<ExportedColumn> sourceColumns;
        try {
            sourceColumns = loadMappedSourceColumns( source, physical );
        } catch ( RuntimeException e ) {
            if ( MappingException.findCause( e ).isPresent() ) {
                throw e;
            }
            throw MappingError.Operation.discoveryFailed( mapping.name(), e );
        }
        if ( sourceColumns == null || sourceColumns.isEmpty() ) {
            throw MappingError.Missing.sourceTable( physical.name, mapping.name(), targetName );
        }

        List<ExportedColumn> orderedColumns = new ArrayList<>( sourceColumns );
        orderedColumns.sort( Comparator.comparingInt( ExportedColumn::physicalPosition ) );
        validateMappedSourceColumns( targetName, mapping, snapshot, physical, orderedColumns );
        PhysicalTable refreshed = buildRefreshedMappedTable( allocation, mapping.targetEntityId(), physical, orderedColumns );
        validateRelToDocumentSourceRefresh( allocation, refreshed, snapshot );
        if ( physical.normalize().equals( refreshed ) ) {
            return Optional.empty();
        }

        if ( !(allocation instanceof AllocationTable tableAllocation) ) {
            throw MappingError.Algebra.allocationMismatch( mapping.id(), allocation.id );
        }
        String description = "Refreshed physical source '" + physical.name + "' for mapping '" + mapping.name() + "'.";
        return Optional.of( new MappedSourceRefresh( description, statement -> source.restoreTable( tableAllocation, List.of( refreshed ), statement.getPrepareContext() ) ) );
    }


    private PhysicalTable getMappedPhysicalTable( AllocationEntity allocation, long mappingId ) {
        AdapterCatalog adapterCatalog = catalog.getAdapterCatalog( allocation.adapterId )
                .orElseThrow( () -> MappingError.Missing.adapterCatalog( allocation.adapterId ) );
        List<PhysicalEntity> physicals = adapterCatalog.getPhysicalsFromAllocs( allocation.id );
        if ( physicals == null || physicals.isEmpty() || physicals.get( 0 ) == null ) {
            throw MappingError.Missing.physicalMetadata( allocation.id );
        }
        if ( !(physicals.get( 0 ) instanceof PhysicalTable table) ) {
            throw MappingError.Unsupported.relationalSourceRequired( mappingId, allocation.id );
        }
        return table;
    }


    private List<ExportedColumn> loadMappedSourceColumns( DataSource<?> source, PhysicalTable physical ) {
        List<ExportedColumn> columns = source.asRelationalDataSource().getExportedColumnsForTable( physical.namespaceName, physical.name );
        if ( columns == null || columns.isEmpty() ) {
            return findRenamedSourceTableColumns( source, physical.namespaceName, physical.name );
        }
        return columns;
    }


    private void validateMappedSourceColumns( String targetName, SchemaMapping mapping, Snapshot snapshot, PhysicalTable physical, List<ExportedColumn> sourceColumns ) {
        Map<String, ExportedColumn> exportedByName = Maps.uniqueIndex( sourceColumns, column -> normalizeIdentifier( column.physicalColumnName() ) );
        SchemaMappingManager.validateRefreshedSourceColumns( targetName, mapping, snapshot.rel(), indexPhysicalColumnsById( physical.columns ),
                exportedByName, ( target, exported ) -> !hasDifferentValueType( target, exported ) );
    }


    private PhysicalTable buildRefreshedMappedTable( AllocationEntity allocation, long targetId, PhysicalTable physical, List<ExportedColumn> orderedColumns ) {
        Map<String, PhysicalColumn> previousByName = Maps.uniqueIndex( physical.columns, column -> normalizeIdentifier( column.name ) );
        List<PhysicalColumn> columns = new ArrayList<>();
        List<Long> sourceKeyIds = new ArrayList<>();
        for ( ExportedColumn exported : orderedColumns ) {
            PhysicalColumn previous = previousByName.get( normalizeIdentifier( exported.physicalColumnName() ) );
            long columnId = previous == null ? IdBuilder.getInstance().getNewFieldId() : previous.id;
            columns.add( new PhysicalColumn(
                    columnId,
                    exported.physicalColumnName(), previous == null ? exported.name() : previous.logicalName,
                    allocation.id, targetId, allocation.adapterId, columns.size(),
                    exported.type(), exported.collectionsType(), exported.length(), exported.scale(), exported.dimension(), exported.cardinality(),
                    exported.nullable(), exported.elementsNullable(), previous == null ? Collation.getDefaultCollation() : previous.collation,
                    previous == null ? null : previous.defaultValue ) );
            if ( exported.primary() ) {
                sourceKeyIds.add( columnId );
            }
        }
        ExportedColumn first = orderedColumns.get( 0 );
        return new PhysicalTable( physical.id, allocation.id, targetId, first.physicalTableName(), columns, physical.namespaceId,
                physical.namespaceName, sourceKeyIds, allocation.adapterId );
    }


    private Map<Long, PhysicalColumn> indexPhysicalColumnsById( List<PhysicalColumn> columns ) {
        return Maps.uniqueIndex( columns, column -> column.id );
    }


    private void validateRelToDocumentSourceRefresh( AllocationEntity allocation, PhysicalTable refreshed, Snapshot snapshot ) {
        var dependents = SchemaMappingManager.sourceAllocationDependents( snapshot, allocation.id );
        if ( dependents.isEmpty() ) {
            return;
        }
        Map<Long, AlgDataType> types = new HashMap<>();
        refreshed.columns.forEach( column -> types.put( column.id, column.getAlgDataType( AlgDataTypeFactory.DEFAULT ) ) );
        for ( var mapping : dependents ) {
            try {
                RelToDocumentMappingRulesValidator.validateSource( mapping.rules(), types, AlgDataTypeFactory.DEFAULT );
            } catch ( MappingException e ) {
                throw MappingError.Incompatible.sourceRefresh( allocation.id, mapping.name(), e );
            }
        }
    }


    private String sourceTableDeletedMessage( LogicalTable table, Snapshot snapshot ) {
        String namespaceName = snapshot.getNamespace( table.namespaceId ).map( n -> n.name ).orElse( String.valueOf( table.namespaceId ) );
        return String.format( "Source table %s.%s was deleted in the source.", namespaceName, table.name );
    }


    private void refreshUnchangedSourcePhysicalMetadata( SourceSchemaRefreshPlan refreshPlan ) {
        AllocationEntity sourceAllocation = refreshPlan.sourceAllocation();
        List<AllocationColumn> refreshedAllocationColumns = catalog.getSnapshot().alloc().getColumns( sourceAllocation.placementId ).stream()
                .filter( c -> c.logicalTableId == refreshPlan.logicalTable().id )
                .sorted( Comparator.comparingInt( AllocationColumn::getPosition ) )
                .collect( Collectors.toCollection( ArrayList::new ) );

        refreshPhysicalSourceTableMetadata(
                refreshPlan.logicalTable(),
                sourceAllocation.unwrapOrThrow( AllocationTable.class ),
                refreshPlan.sourceSchemaName(),
                refreshPlan.sourceTableName(),
                refreshPlan.currentLogicalColumns(),
                refreshedAllocationColumns,
                refreshPlan.orderedSourceColumns()
        );
    }


    @Override
    public List<String> refreshSourceCollectionIfNeeded( long entityId, Statement statement ) {
        return refreshSourceCollectionIfNeeded( entityId, statement, true );
    }


    @Override
    public List<String> previewSynchronizedSourceCollectionRefresh( long entityId ) {
        return refreshSourceCollectionIfNeeded( entityId, null, false );
    }


    private List<String> refreshSourceCollectionIfNeeded( long entityId, Statement statement, boolean dropDeletedCollection ) {
        Snapshot snapshot = catalog.getSnapshot();
        LogicalCollection collection = snapshot.doc().getCollection( entityId ).orElseThrow();
        var derived = SchemaMappingManager.relToDocumentMapping( snapshot, entityId );
        if ( derived.isPresent() ) {
            var state = RelToDocumentMappingState.load( catalog, derived.get().id() );
            if ( statement == null ) {
                var plan = buildSourceSchemaRefreshPlan( state.sourceTable(), state.sourceAllocation(), snapshot );
                if ( plan.sourceEntityDeleted() ) {
                    SchemaMappingManager.validateSourceEntityRemoval( snapshot, state.sourceTable().id );
                }
                if ( plan.unsupported() || plan.orderedSourceColumns().isEmpty() ) {
                    return List.of();
                }
                validateRelToDocumentSourceRefresh( state.sourceAllocation(), buildRefreshedMappedTable( state.sourceAllocation(), state.sourceTable().id,
                        state.physical(), plan.orderedSourceColumns() ), snapshot );
                return plan.changeDescriptions();
            }
            var changes = refreshSourceSchemaIfNeeded( state.sourceTable().id, statement );
            RelToDocumentMappingState.load( catalog, derived.get().id() );
            return changes;
        }

        if ( collection.entityType != EntityType.SOURCE ) {
            return List.of();
        }

        var allocations = snapshot.alloc().getFromLogical( collection.id );
        Map<Long, SourceCollectionDiscovery> discoveries = new HashMap<>();
        var deleted = allocations.stream().filter( allocation -> {
            var discovery = discoveries.computeIfAbsent( allocation.adapterId, id -> buildSourceCollectionDiscovery( id, snapshot ) );
            return discovery != null && !discovery.exportedCollectionsByIdentifier().containsKey( getSourceCollectionIdentifier( collection, allocation ) );
        } ).toList();
        if ( deleted.isEmpty() ) {
            return List.of();
        }

        if ( dropDeletedCollection ) {
            if ( deleted.size() == allocations.size() ) {
                dropCollection( collection, statement );
            } else {
                deleted.forEach( allocation -> removeDocumentSource( collection, allocation, statement ) );
            }
        }
        return deleted.size() == allocations.size() ? List.of( sourceCollectionDeletedMessage( collection, snapshot ) )
                : List.of( "Removed source mapping from collection " + collection.name + "." );
    }


    private String sourceCollectionDeletedMessage( LogicalCollection collection, Snapshot snapshot ) {
        String namespaceName = snapshot.getNamespace( collection.namespaceId ).map( n -> n.name ).orElse( String.valueOf( collection.namespaceId ) );
        return String.format( "Source collection %s.%s was deleted in the source.", namespaceName, collection.name );
    }


    private SourceSchemaRefreshPlan buildSourceSchemaRefreshPlan( LogicalTable logicalTable, AllocationEntity sourceAllocation, Snapshot snapshot ) {
        long sourceAdapterId = sourceAllocation.adapterId;

        DataSource<?> sourceAdapter = AdapterManager.getInstance().getSource( sourceAdapterId ).orElseThrow();
        if ( !supportsDynamicSourceTableDiscovery( sourceAdapter ) ) {
            return SourceSchemaRefreshPlan.unsupported( logicalTable );
        }

        AdapterCatalog sourceAdapterCatalog = catalog
                .getAdapterCatalog( sourceAdapterId )
                .orElseThrow( () -> new GenericRuntimeException( "No adapter catalog found for adapter %s", sourceAdapterId ) );

        List<PhysicalEntity> sourcePhysicalEntities = sourceAdapterCatalog.getPhysicalsFromAllocs( sourceAllocation.id );
        if ( sourcePhysicalEntities == null || sourcePhysicalEntities.isEmpty() ) {
            return SourceSchemaRefreshPlan.unsupported( logicalTable );
        }

        PhysicalEntity currentPhysicalEntity = sourcePhysicalEntities.stream()
                .findFirst()
                .orElseThrow( () -> new GenericRuntimeException( "No physical entity found for allocation %s", sourceAllocation.id ) );

        PhysicalTable currentPolyphenyPhysicalTable = currentPhysicalEntity.unwrapOrThrow( PhysicalTable.class );

        String sourceTableName = currentPolyphenyPhysicalTable.name;
        String sourceSchemaName = currentPolyphenyPhysicalTable.namespaceName;

        // Columns currently reported by the external source for this table
        List<ExportedColumn> currentSourceColumns =
                sourceAdapter.asRelationalDataSource()
                        .getExportedColumnsForTable( sourceSchemaName, sourceTableName );

        if ( currentSourceColumns == null || currentSourceColumns.isEmpty() ) {
            currentSourceColumns = findRenamedSourceTableColumns( sourceAdapter, sourceSchemaName, sourceTableName );
            if ( currentSourceColumns == null || currentSourceColumns.isEmpty() ) {
                return SourceSchemaRefreshPlan.deleted( logicalTable, sourceSchemaName, sourceTableName );
            }
            ExportedColumn firstColumn = currentSourceColumns.get( 0 );
            sourceSchemaName = firstColumn.physicalSchemaName();
            sourceTableName = firstColumn.physicalTableName();
        }

        // Keep only columns that belong to the expected schema
        if ( sourceSchemaName != null ) {
            String currentSourceSchemaName = sourceSchemaName;
            currentSourceColumns = currentSourceColumns.stream()
                    .filter( c -> currentSourceSchemaName.equalsIgnoreCase( c.physicalSchemaName() ) )
                    .toList();
        }
        if ( currentSourceColumns.isEmpty() ) {
            return SourceSchemaRefreshPlan.deleted( logicalTable, sourceSchemaName, sourceTableName );
        }
        List<ExportedForeignKey> currentSourceForeignKeys = sourceAdapter.asRelationalDataSource()
                .getExportedForeignKeysForTable( sourceSchemaName, sourceTableName );

        List<ExportedColumn> orderedSourceColumns = currentSourceColumns.stream()
                .sorted( Comparator.comparingInt( ExportedColumn::physicalPosition ) )
                .toList();

        Set<String> sourcePhysicalColumnNames = orderedSourceColumns.stream()
                .map( c -> normalizeIdentifier( c.physicalColumnName() ) )
                .collect( Collectors.toSet() );

        Map<String, ExportedColumn> sourceColumnsByPhysicalName = orderedSourceColumns.stream()
                .collect( Collectors.toMap( c -> normalizeIdentifier( c.physicalColumnName() ), c -> c, ( left, right ) -> left ) );

        List<LogicalColumn> currentLogicalColumns = sortByPosition( snapshot.rel().getColumns( logicalTable.id ) );

        // Names of columns currently known in Polypheny's physical representation
        Set<String> polyphenyPhysicalColumnNames = currentPolyphenyPhysicalTable.columns.stream()
                .map( c -> normalizeIdentifier( c.name ) )
                .collect( Collectors.toSet() );

        // Columns that exist in the source but not yet in Polypheny
        List<ExportedColumn> missingColumns = orderedSourceColumns.stream()
                .filter( c -> !polyphenyPhysicalColumnNames.contains( normalizeIdentifier( c.physicalColumnName() ) ) )
                .toList();

        // Columns that exist in Polypheny but no longer exist in the source
        List<LogicalColumn> droppedColumns = currentLogicalColumns.stream()
                .filter( logicalColumn -> !sourcePhysicalColumnNames.contains( normalizeIdentifier( logicalColumn.name ) ) )
                .sorted( Comparator.comparingInt( LogicalColumn::getPosition ).reversed() )
                .toList();

        // Columns that exist in both systems but whose type differs
        List<PhysicalColumn> changedTypeColumns = currentPolyphenyPhysicalTable.columns.stream()
                .filter( physicalColumn -> sourceColumnsByPhysicalName.containsKey( normalizeIdentifier( physicalColumn.name ) ) )
                .filter( physicalColumn -> hasDifferentType( physicalColumn, sourceColumnsByPhysicalName.get( normalizeIdentifier( physicalColumn.name ) ) ) )
                .sorted( Comparator.comparingInt( PhysicalColumn::getPosition ) )
                .toList();

        boolean hasReorderedColumns = hasReorderedColumns( currentLogicalColumns, orderedSourceColumns );
        List<String> currentSourceKey = currentPolyphenyPhysicalTable.columns.stream()
                .filter( column -> currentPolyphenyPhysicalTable.uniqueFieldIds.contains( column.id ) ).map( column -> column.name ).toList();
        List<String> refreshedSourceKey = orderedSourceColumns.stream().filter( ExportedColumn::primary ).map( ExportedColumn::physicalColumnName ).toList();
        boolean hasChangedForeignKeys = hasChangedForeignKeys( logicalTable, currentSourceForeignKeys, currentLogicalColumns, snapshot, sourceAdapterCatalog, sourceAdapterId );
        List<String> changeDescriptions = buildSourceSchemaChangeDescriptions(
                logicalTable,
                currentLogicalColumns,
                currentSourceForeignKeys,
                missingColumns,
                droppedColumns,
                changedTypeColumns.stream()
                        .filter( column -> hasDifferentTypeWithoutNullability( column, sourceColumnsByPhysicalName.get( normalizeIdentifier( column.name ) ) ) )
                        .map( PhysicalColumn::getName )
                        .toList(),
                changedTypeColumns.stream()
                        .filter( column -> hasDifferentNullability( column, sourceColumnsByPhysicalName.get( normalizeIdentifier( column.name ) ) ) )
                        .map( column -> formatNullabilityChange( column.name, column.nullable, sourceColumnsByPhysicalName.get( normalizeIdentifier( column.name ) ).nullable() ) )
                        .toList(),
                hasReorderedColumns,
                describePrimaryKeyChange( currentSourceKey, refreshedSourceKey, "source primary key" ),
                snapshot,
                sourceAdapterCatalog,
                sourceAdapterId,
                true );

        return SourceSchemaRefreshPlan.builder()
                .logicalTable( logicalTable )
                .sourceAllocation( sourceAllocation )
                .sourceSchemaName( sourceSchemaName )
                .sourceTableName( sourceTableName )
                .sourceAdapterCatalog( sourceAdapterCatalog )
                .sourceAdapterId( sourceAdapterId )
                .currentLogicalColumns( currentLogicalColumns )
                .orderedSourceColumns( orderedSourceColumns )
                .sourceForeignKeys( currentSourceForeignKeys )
                .sourceColumnsByPhysicalName( sourceColumnsByPhysicalName )
                .missingColumns( missingColumns )
                .droppedColumns( droppedColumns )
                .changedTypeColumns( changedTypeColumns )
                .hasReorderedColumns( hasReorderedColumns )
                .hasChangedForeignKeys( hasChangedForeignKeys )
                .changeDescriptions( changeDescriptions )
                .unsupported( false )
                .sourceEntityDeleted( false )
                .build();
    }


    @Override
    public List<String> previewSynchronizedSourceMaterializationRefresh( long entityId ) {
        return buildSynchronizedSourceMaterializationRefreshPlan( entityId ).changeDescriptions();
    }


    @Override
    public List<String> refreshSynchronizedSourceMaterializationColumns( long entityId, Statement statement ) {
        SynchronizedSourceMaterializationRefreshPlan plan = buildSynchronizedSourceMaterializationRefreshPlan( entityId );
        if ( plan.sourceEntityDeleted() ) {
            return plan.changeDescriptions();
        }
        if ( plan.missingColumns().isEmpty() && plan.droppedColumns().isEmpty() && plan.changedTypeColumns().isEmpty() && !plan.hasReorderedColumns() && plan.primaryKeyChangeDescription() == null && plan.applicableForeignKeyChangeDescriptions().isEmpty() ) {
            return List.of();
        }

        LogicalTable connectedTable = plan.connectedTable();
        AllocationEntity connectedAllocation = plan.connectedAllocation();
        List<LogicalColumn> refreshedLogicalColumns = new ArrayList<>( plan.connectedColumns() );
        List<AllocationColumn> refreshedAllocationColumns = catalog.getSnapshot().alloc().getColumns( connectedAllocation.placementId ).stream()
                .filter( c -> c.logicalTableId == connectedTable.id )
                .sorted( Comparator.comparingInt( AllocationColumn::getPosition ) )
                .collect( Collectors.toCollection( ArrayList::new ) );
        List<LogicalColumn> addedColumns = new ArrayList<>();
        List<String> appliedChanges = new ArrayList<>();

        for ( ExportedColumn missing : plan.missingColumns() ) {
            addMissingSourceColumnForRefresh(
                    connectedTable,
                    missing,
                    missing.name(),
                    null,
                    connectedAllocation,
                    refreshedLogicalColumns,
                    refreshedAllocationColumns );
            addedColumns.add( refreshedLogicalColumns.get( refreshedLogicalColumns.size() - 1 ) );
        }

        List<Long> changedTypeColumnIds = new ArrayList<>();
        for ( LogicalColumn changedTypeColumn : plan.changedTypeColumns() ) {
            ExportedColumn sourceColumn = plan.sourceColumnsByPhysicalName().get( normalizeIdentifier( changedTypeColumn.name ) );
            updateSourceColumnTypeForRefresh(
                    connectedTable,
                    changedTypeColumn.name,
                    sourceColumn,
                    refreshedLogicalColumns );
            changedTypeColumnIds.add( changedTypeColumn.id );
        }

        statement.getTransaction().attachCommitAction( () -> {
            for ( AllocationEntity allocationEntity : catalog.getSnapshot().alloc().getAllocsOfPlacement( connectedAllocation.placementId ) ) {
                if ( allocationEntity.logicalId != connectedTable.id ) {
                    continue;
                }
                for ( LogicalColumn addedColumn : addedColumns ) {
                    AdapterManager.getInstance().getStore( connectedAllocation.adapterId ).orElseThrow()
                            .addColumn( statement.getPrepareContext(), allocationEntity.id, addedColumn );
                }
            }
        } );

        List<Long> refreshedPkIds = syncSourcePrimaryKeyForRefresh( connectedTable, plan.orderedSourceColumns(), refreshedLogicalColumns, statement );
        List<Long> refreshedForeignKeyColumnIds = syncSynchronizedSourceForeignKeysForRefresh(
                connectedTable,
                plan.sourceForeignKeySignatures(),
                statement,
                catalog.getLogicalRel( connectedTable.namespaceId ),
                catalog.getSnapshot() );
        catalog.updateSnapshot();
        for ( LogicalColumn dropped : plan.droppedColumns() ) {
            dropRemovedSourceColumnForRefresh(
                    connectedTable,
                    dropped,
                    statement,
                    catalog.getSnapshot().rel(),
                    catalog.getSnapshot().alloc().getColumnFromLogical( dropped.id ).orElse( List.of() ),
                    refreshedLogicalColumns,
                    refreshedAllocationColumns,
                    refreshedPkIds,
                    refreshedForeignKeyColumnIds );
            compactLogicalColumnPositionsAfterDrop( connectedTable, refreshedLogicalColumns );
        }
        if ( plan.hasReorderedColumns() ) {
            syncSynchronizedMaterializedColumnPositionsForRefresh(
                    connectedTable,
                    plan.orderedSourceColumns(),
                    refreshedLogicalColumns );
        }

        catalog.updateSnapshot();
        for ( long changedTypeColumnId : changedTypeColumnIds ) {
            statement.getTransaction().attachCommitAction( () -> AdapterManager.getInstance().getStore( connectedAllocation.adapterId )
                    .orElseThrow()
                    .updateColumnType(
                            statement.getPrepareContext(),
                            connectedAllocation.id,
                            catalog.getSnapshot().rel().getColumn( changedTypeColumnId ).orElseThrow() ) );
        }
        statement.getQueryProcessor().resetCaches();
        if ( !plan.missingColumns().isEmpty() ) {
            appliedChanges.add( "Added columns: " + joinNames( plan.missingColumns().stream().map( ExportedColumn::physicalColumnName ).toList() ) );
        }
        if ( !plan.droppedColumns().isEmpty() ) {
            appliedChanges.add( "Removed columns: " + joinNames( plan.droppedColumns().stream().map( LogicalColumn::getName ).toList() ) );
        }
        if ( !plan.changedTypeColumns().isEmpty() ) {
            List<String> changedTypeColumnNames = plan.changedTypeColumns().stream()
                    .filter( column -> hasDifferentTypeWithoutNullability( column, plan.sourceColumnsByPhysicalName().get( normalizeIdentifier( column.name ) ) ) )
                    .map( LogicalColumn::getName )
                    .toList();
            List<String> changedNullabilityDescriptions = plan.changedTypeColumns().stream()
                    .filter( column -> hasDifferentNullability( column, plan.sourceColumnsByPhysicalName().get( normalizeIdentifier( column.name ) ) ) )
                    .map( column -> formatNullabilityChange( column.name, column.nullable, plan.sourceColumnsByPhysicalName().get( normalizeIdentifier( column.name ) ).nullable() ) )
                    .toList();
            if ( !changedTypeColumnNames.isEmpty() ) {
                appliedChanges.add( "Changed column types: " + joinNames( changedTypeColumnNames ) );
            }
            if ( !changedNullabilityDescriptions.isEmpty() ) {
                appliedChanges.add( "Changed column nullability: " + String.join( ", ", changedNullabilityDescriptions ) );
            }
        }
        if ( plan.hasReorderedColumns() ) {
            appliedChanges.add( "Changed column order" );
        }
        if ( plan.primaryKeyChangeDescription() != null ) {
            appliedChanges.add( plan.primaryKeyChangeDescription() );
        }
        appliedChanges.addAll( plan.applicableForeignKeyChangeDescriptions() );
        return appliedChanges;
    }


    private SynchronizedSourceMaterializationRefreshPlan buildSynchronizedSourceMaterializationRefreshPlan( long entityId ) {
        Snapshot snapshot = catalog.getSnapshot();
        LogicalTable connectedTable = snapshot.rel().getTable( entityId ).orElseThrow();
        if ( connectedTable.synchronizedSourceEntityId == null ) {
            return SynchronizedSourceMaterializationRefreshPlan.empty( connectedTable );
        }

        LogicalTable sourceTable = snapshot.rel().getTable( connectedTable.synchronizedSourceEntityId ).orElseThrow();
        List<AllocationEntity> sourceAllocations = snapshot.alloc().getFromLogical( sourceTable.id );
        if ( sourceAllocations.size() != 1 ) {
            throw new GenericRuntimeException(
                    "Expected exactly one placement for source table '" + sourceTable.name +
                            "', but found " + sourceAllocations.size()
            );
        }
        List<AllocationEntity> connectedAllocations = snapshot.alloc().getFromLogical( connectedTable.id );
        if ( connectedAllocations.size() != 1 ) {
            throw new GenericRuntimeException(
                    "Expected exactly one placement for synchronized materialization '" + connectedTable.name +
                            "', but found " + connectedAllocations.size()
            );
        }

        SourceSchemaRefreshPlan sourceRefreshPlan = buildSourceSchemaRefreshPlan( sourceTable, sourceAllocations.get( 0 ), snapshot );
        if ( sourceRefreshPlan.sourceEntityDeleted() ) {
            return SynchronizedSourceMaterializationRefreshPlan.sourceDeleted( connectedTable, sourceTableDeletedMessage( sourceTable, snapshot ) );
        }
        if ( sourceRefreshPlan.unsupported() || sourceRefreshPlan.orderedSourceColumns().isEmpty() ) {
            return SynchronizedSourceMaterializationRefreshPlan.empty( connectedTable );
        }

        List<LogicalColumn> connectedColumns = sortByPosition( snapshot.rel().getColumns( connectedTable.id ) );
        Set<String> sourcePhysicalColumnNames = sourceRefreshPlan.orderedSourceColumns().stream()
                .map( c -> normalizeIdentifier( c.physicalColumnName() ) )
                .collect( Collectors.toSet() );
        Set<String> connectedColumnNames = connectedColumns.stream()
                .map( c -> normalizeIdentifier( c.name ) )
                .collect( Collectors.toSet() );
        Map<String, ExportedColumn> sourceColumnsByPhysicalName = sourceRefreshPlan.sourceColumnsByPhysicalName();

        List<ExportedColumn> missingColumns = sourceRefreshPlan.orderedSourceColumns().stream()
                .filter( c -> !connectedColumnNames.contains( normalizeIdentifier( c.physicalColumnName() ) ) )
                .toList();
        List<LogicalColumn> droppedColumns = connectedColumns.stream()
                .filter( logicalColumn -> !sourcePhysicalColumnNames.contains( normalizeIdentifier( logicalColumn.name ) ) )
                .sorted( Comparator.comparingInt( LogicalColumn::getPosition ).reversed() )
                .toList();
        List<LogicalColumn> changedTypeColumns = connectedColumns.stream()
                .filter( logicalColumn -> sourceColumnsByPhysicalName.containsKey( normalizeIdentifier( logicalColumn.name ) ) )
                .filter( logicalColumn -> hasDifferentType( logicalColumn, sourceColumnsByPhysicalName.get( normalizeIdentifier( logicalColumn.name ) ) ) )
                .sorted( Comparator.comparingInt( LogicalColumn::getPosition ) )
                .toList();
        boolean hasReorderedColumns = hasReorderedColumns( connectedColumns, sourceRefreshPlan.orderedSourceColumns() );
        String primaryKeyChangeDescription = buildPrimaryKeyChangeDescription(
                connectedTable,
                connectedColumns,
                sourceRefreshPlan.orderedSourceColumns(),
                snapshot.rel() );
        SynchronizedForeignKeyRefreshInfo foreignKeyRefreshInfo = getSynchronizedSourceForeignKeyRefreshInfo(
                sourceRefreshPlan.sourceForeignKeys(),
                connectedColumns,
                snapshot,
                sourceRefreshPlan.sourceAdapterCatalog(),
                sourceRefreshPlan.sourceAdapterId() );
        List<String> changeDescriptions = buildSourceSchemaChangeDescriptions(
                connectedTable,
                connectedColumns,
                List.of(),
                missingColumns,
                droppedColumns,
                changedTypeColumns.stream()
                        .filter( column -> hasDifferentTypeWithoutNullability( column, sourceColumnsByPhysicalName.get( normalizeIdentifier( column.name ) ) ) )
                        .map( LogicalColumn::getName )
                        .toList(),
                changedTypeColumns.stream()
                        .filter( column -> hasDifferentNullability( column, sourceColumnsByPhysicalName.get( normalizeIdentifier( column.name ) ) ) )
                        .map( column -> formatNullabilityChange( column.name, column.nullable, sourceColumnsByPhysicalName.get( normalizeIdentifier( column.name ) ).nullable() ) )
                        .toList(),
                hasReorderedColumns,
                primaryKeyChangeDescription,
                snapshot,
                sourceRefreshPlan.sourceAdapterCatalog(),
                sourceRefreshPlan.sourceAdapterId(),
                false );
        List<String> applicableForeignKeyChangeDescriptions = buildForeignKeyChangeDescriptions( connectedTable, foreignKeyRefreshInfo.signatures(), snapshot );
        changeDescriptions.addAll( applicableForeignKeyChangeDescriptions );
        changeDescriptions.addAll( foreignKeyRefreshInfo.blockedDescriptions() );

        return SynchronizedSourceMaterializationRefreshPlan.builder()
                .connectedTable( connectedTable )
                .connectedAllocation( connectedAllocations.get( 0 ) )
                .connectedColumns( connectedColumns )
                .missingColumns( missingColumns )
                .droppedColumns( droppedColumns )
                .changedTypeColumns( changedTypeColumns )
                .sourceColumnsByPhysicalName( sourceColumnsByPhysicalName )
                .orderedSourceColumns( sourceRefreshPlan.orderedSourceColumns() )
                .sourceForeignKeySignatures( foreignKeyRefreshInfo.signatures() )
                .hasReorderedColumns( hasReorderedColumns )
                .primaryKeyChangeDescription( primaryKeyChangeDescription )
                .applicableForeignKeyChangeDescriptions( applicableForeignKeyChangeDescriptions )
                .changeDescriptions( changeDescriptions )
                .sourceEntityDeleted( false )
                .build();
    }


    private void applySourceSchemaRefreshPlan( SourceSchemaRefreshPlan refreshPlan, Statement statement ) {
        LogicalTable logicalTable = refreshPlan.logicalTable();
        AllocationEntity sourceAllocation = refreshPlan.sourceAllocation();
        List<LogicalColumn> refreshedLogicalColumns = new ArrayList<>( refreshPlan.currentLogicalColumns() );
        List<AllocationColumn> refreshedAllocationColumns = catalog.getSnapshot().alloc().getColumns( sourceAllocation.placementId ).stream()
                .filter( c -> c.logicalTableId == refreshPlan.logicalTable().id )
                .sorted( Comparator.comparingInt( AllocationColumn::getPosition ) )
                .collect( Collectors.toCollection( ArrayList::new ) );

        for ( ExportedColumn missing : refreshPlan.missingColumns() ) {
            addMissingSourceColumnForRefresh(
                    logicalTable,
                    missing,
                    missing.name(),
                    null,
                    sourceAllocation,
                    refreshedLogicalColumns,
                    refreshedAllocationColumns
            );
        }

        if ( !refreshPlan.changedTypeColumns().isEmpty() ) {
            for ( PhysicalColumn changedTypeColumn : refreshPlan.changedTypeColumns() ) {
                ExportedColumn sourceColumn = refreshPlan.sourceColumnsByPhysicalName().get( normalizeIdentifier( changedTypeColumn.name ) );
                updateSourceColumnTypeForRefresh(
                        logicalTable,
                        changedTypeColumn.logicalName,
                        sourceColumn,
                        refreshedLogicalColumns
                );
            }
        }

        List<Long> logicalPrimaryKeyIds = getCurrentPrimaryKeyIds( logicalTable, catalog.getSnapshot().rel() );
        List<Long> refreshedForeignKeyColumnIds = syncSourceForeignKeysForRefresh(
                logicalTable,
                refreshPlan.sourceForeignKeys(),
                refreshedLogicalColumns,
                statement,
                catalog.getSnapshot(),
                refreshPlan.sourceAdapterCatalog(),
                refreshPlan.sourceAdapterId() );

        for ( LogicalColumn dropped : refreshPlan.droppedColumns() ) {
            dropRemovedSourceColumnForRefresh(
                    logicalTable,
                    dropped,
                    statement,
                    catalog.getSnapshot().rel(),
                    catalog.getSnapshot().alloc().getColumnFromLogical( dropped.id ).orElse( List.of() ),
                    refreshedLogicalColumns,
                    refreshedAllocationColumns,
                    logicalPrimaryKeyIds,
                    refreshedForeignKeyColumnIds
            );
        }

        syncSourceColumnPositionsForRefresh( logicalTable, sourceAllocation, refreshPlan.orderedSourceColumns(), refreshedLogicalColumns, refreshedAllocationColumns );

        refreshPhysicalSourceTableMetadata(
                logicalTable,
                sourceAllocation.unwrapOrThrow( AllocationTable.class ),
                refreshPlan.sourceSchemaName(),
                refreshPlan.sourceTableName(),
                refreshedLogicalColumns,
                refreshedAllocationColumns,
                refreshPlan.orderedSourceColumns()
        );
    }


    private void dropRemovedSourceColumnForRefresh(
            LogicalTable table,
            LogicalColumn column,
            Statement statement,
            LogicalRelSnapshot relSnapshot,
            List<AllocationColumn> allocationColumnsForDroppedColumn,
            List<LogicalColumn> refreshedLogicalColumns,
            List<AllocationColumn> refreshedAllocationColumns,
            List<Long> refreshedPkIds,
            List<Long> refreshedForeignKeyColumnIds ) {

        validateDropColumn( table, column, statement, relSnapshot, refreshedLogicalColumns, refreshedPkIds, refreshedForeignKeyColumnIds );
        deleteColumnFromCatalog( table, statement, column, allocationColumnsForDroppedColumn );
        refreshedLogicalColumns.removeIf( c -> c.id == column.id );
        refreshedAllocationColumns.removeIf( c -> c.columnId == column.id );

        prepareMonitoring( statement, Kind.DROP_COLUMN, table, column );
    }


    private void compactLogicalColumnPositionsAfterDrop(
            LogicalTable table,
            List<LogicalColumn> refreshedLogicalColumns ) {

        List<LogicalColumn> sortedColumns = sortByPosition( refreshedLogicalColumns );
        for ( int i = 0; i < sortedColumns.size(); i++ ) {
            int position = i + 1;
            LogicalColumn column = sortedColumns.get( i );
            if ( column.position != position ) {
                catalog.getLogicalRel( table.namespaceId ).setColumnPosition( column.id, position );
                replaceLogicalColumn( refreshedLogicalColumns, column.toBuilder().position( position ).build() );
            }
        }
    }


    private void syncSynchronizedMaterializedColumnPositionsForRefresh(
            LogicalTable table,
            List<ExportedColumn> sourceColumns,
            List<LogicalColumn> refreshedLogicalColumns ) {

        Map<String, LogicalColumn> logicalColumnsByName = getLogicalColumnsByName( refreshedLogicalColumns );
        List<LogicalColumn> orderedLogicalColumns = sourceColumns.stream()
                .filter( c -> logicalColumnsByName.containsKey( normalizeIdentifier( c.physicalColumnName() ) ) )
                .sorted( Comparator.comparingInt( ExportedColumn::physicalPosition ) )
                .map( c -> logicalColumnsByName.get( normalizeIdentifier( c.physicalColumnName() ) ) )
                .collect( Collectors.toCollection( ArrayList::new ) );

        Set<Long> orderedColumnIds = orderedLogicalColumns.stream().map( c -> c.id ).collect( Collectors.toSet() );
        refreshedLogicalColumns.stream()
                .filter( c -> !orderedColumnIds.contains( c.id ) )
                .sorted( Comparator.comparingInt( LogicalColumn::getPosition ) )
                .forEach( orderedLogicalColumns::add );

        for ( int i = 0; i < orderedLogicalColumns.size(); i++ ) {
            int position = i + 1;
            LogicalColumn logicalColumn = orderedLogicalColumns.get( i );
            if ( logicalColumn.position != position ) {
                catalog.getLogicalRel( table.namespaceId ).setColumnPosition( logicalColumn.id, position );
                replaceLogicalColumn( refreshedLogicalColumns, logicalColumn.toBuilder().position( position ).build() );
            }
        }

        refreshedLogicalColumns.sort( Comparator.comparingInt( LogicalColumn::getPosition ) );
    }


    private void addMissingSourceColumnForRefresh(
            LogicalTable table,
            ExportedColumn exportedColumn,
            String columnLogicalName,
            PolyValue defaultValue,
            AllocationEntity allocation,
            List<LogicalColumn> refreshedLogicalColumns,
            List<AllocationColumn> refreshedAllocationColumns ) {

        validateSourceColumnDoesNotExist( table, columnLogicalName, refreshedLogicalColumns );

        AddedSourceColumn addedColumn = addSourceColumnToCatalog(
                table,
                exportedColumn,
                columnLogicalName,
                defaultValue,
                allocation,
                refreshedLogicalColumns.size() + 1,
                exportedColumn.physicalPosition()
        );

        refreshedLogicalColumns.add( addedColumn.logicalColumn() );
        refreshedAllocationColumns.add( addedColumn.allocationColumn() );
    }


    private void validateSourceColumnDoesNotExist( LogicalTable table, String columnLogicalName, List<LogicalColumn> columns ) {
        if ( columns.stream().anyMatch( c -> c.name.equalsIgnoreCase( columnLogicalName ) ) ) {
            throw new GenericRuntimeException(
                    "There already exists a column with name %s on table %s",
                    columnLogicalName,
                    table.name
            );
        }
    }


    private AddedSourceColumn addSourceColumnToCatalog(
            LogicalTable table,
            ExportedColumn exportedColumn,
            String columnLogicalName,
            PolyValue defaultValue,
            AllocationEntity allocation,
            int logicalPosition,
            int allocationPosition ) {

        LogicalRelationalCatalog logicalCatalog = catalog.getLogicalRel( table.namespaceId );
        AllocationRelationalCatalog allocationCatalog = catalog.getAllocRel( table.namespaceId );

        LogicalColumn addedColumn = logicalCatalog.addColumn(
                columnLogicalName,
                table.id,
                logicalPosition,
                exportedColumn.type(),
                exportedColumn.collectionsType(),
                exportedColumn.length(),
                exportedColumn.scale(),
                exportedColumn.dimension(),
                exportedColumn.cardinality(),
                exportedColumn.nullable(),
                exportedColumn.elementsNullable(),
                Collation.getDefaultCollation()
        );

        addedColumn = addDefaultValue( table.namespaceId, defaultValue, addedColumn );

        AllocationColumn addedAllocationColumn = allocationCatalog.addColumn(
                allocation.placementId,
                table.id,
                addedColumn.id,
                allocation.adapterId,
                PlacementType.STATIC,
                allocationPosition
        );

        return new AddedSourceColumn( addedColumn, addedAllocationColumn );
    }


    private void updateSourceColumnTypeForRefresh(
            LogicalTable table,
            String columnName,
            ExportedColumn sourceColumn,
            List<LogicalColumn> refreshedLogicalColumns ) {

        LogicalColumn logicalColumn = refreshedLogicalColumns.stream()
                .filter( c -> c.name.equalsIgnoreCase( columnName ) )
                .findFirst()
                .orElseThrow();

        LogicalRelationalCatalog logicalCatalog = catalog.getLogicalRel( table.namespaceId );
        logicalCatalog.setColumnType(
                logicalColumn.id,
                sourceColumn.type(),
                sourceColumn.collectionsType(),
                sourceColumn.length(),
                sourceColumn.scale(),
                sourceColumn.dimension(),
                sourceColumn.cardinality(),
                sourceColumn.elementsNullable() );
        logicalCatalog.setNullable( logicalColumn.id, sourceColumn.nullable() );

        LogicalColumn refreshedColumn = logicalColumn.toBuilder()
                .type( sourceColumn.type() )
                .collectionsType( sourceColumn.collectionsType() )
                .length( sourceColumn.length() )
                .scale( sourceColumn.scale() )
                .dimension( sourceColumn.dimension() )
                .cardinality( sourceColumn.cardinality() )
                .nullable( sourceColumn.nullable() )
                .build();

        replaceLogicalColumn( refreshedLogicalColumns, refreshedColumn );
    }


    private boolean syncSourceColumnPositionsForRefresh(
            LogicalTable table,
            AllocationEntity allocation,
            List<ExportedColumn> sourceColumns,
            List<LogicalColumn> refreshedLogicalColumns,
            List<AllocationColumn> refreshedAllocationColumns ) {

        Map<String, LogicalColumn> logicalColumnsByName = getLogicalColumnsByName( refreshedLogicalColumns );

        Map<Long, AllocationColumn> allocationColumnsByColumnId = refreshedAllocationColumns.stream()
                .collect( Collectors.toMap( c -> c.columnId, c -> c, ( left, right ) -> left ) );

        LogicalRelationalCatalog logicalCatalog = catalog.getLogicalRel( table.namespaceId );
        AllocationRelationalCatalog allocationCatalog = catalog.getAllocRel( table.namespaceId );

        List<LogicalColumn> orderedLogicalColumns = sourceColumns.stream()
                .filter( c -> logicalColumnsByName.containsKey( normalizeIdentifier( c.physicalColumnName() ) ) )
                .sorted( Comparator.comparingInt( ExportedColumn::physicalPosition ) )
                .map( c -> logicalColumnsByName.get( normalizeIdentifier( c.physicalColumnName() ) ) )
                .collect( Collectors.toCollection( ArrayList::new ) );

        Set<Long> orderedColumnIds = orderedLogicalColumns.stream().map( c -> c.id ).collect( Collectors.toSet() );
        refreshedLogicalColumns.stream()
                .filter( c -> !orderedColumnIds.contains( c.id ) )
                .sorted( Comparator.comparingInt( LogicalColumn::getPosition ) )
                .forEach( orderedLogicalColumns::add );

        boolean changed = false;
        for ( int i = 0; i < orderedLogicalColumns.size(); i++ ) {
            int position = i + 1;
            LogicalColumn logicalColumn = orderedLogicalColumns.get( i );
            LogicalColumn positionedLogicalColumn = logicalColumn;
            if ( logicalColumn.position != position ) {
                logicalCatalog.setColumnPosition( logicalColumn.id, position );
                positionedLogicalColumn = logicalColumn.toBuilder().position( position ).build();
                changed = true;
            }

            replaceLogicalColumn( refreshedLogicalColumns, positionedLogicalColumn );
            orderedLogicalColumns.set( i, positionedLogicalColumn );

            AllocationColumn allocationColumn = allocationColumnsByColumnId.get( logicalColumn.id );
            if ( allocationColumn != null && allocationColumn.position != position ) {
                // Replace the placement record while preserving the referenced column's identity.
                AllocationColumn positionedAllocationColumn = allocationCatalog.addColumn(
                        allocationColumn.placementId,
                        allocationColumn.logicalTableId,
                        allocationColumn.columnId,
                        allocation.adapterId,
                        allocationColumn.placementType,
                        position );
                replaceAllocationColumn( refreshedAllocationColumns, positionedAllocationColumn );
                changed = true;
            }
        }

        refreshedLogicalColumns.sort( Comparator.comparingInt( LogicalColumn::getPosition ) );
        refreshedAllocationColumns.sort( Comparator.comparingInt( AllocationColumn::getPosition ) );
        return changed;
    }


    private void replaceLogicalColumn( List<LogicalColumn> columns, LogicalColumn replacement ) {
        for ( int i = 0; i < columns.size(); i++ ) {
            if ( columns.get( i ).id == replacement.id ) {
                columns.set( i, replacement );
                return;
            }
        }
    }


    private void validateDropColumn(
            LogicalTable table,
            LogicalColumn column,
            Statement statement,
            LogicalRelSnapshot snapshot,
            List<LogicalColumn> columns,
            List<Long> refreshedPkIds,
            List<Long> refreshedForeignKeyColumnIds ) {

        if ( columns.size() < 2 ) {
            throw new GenericRuntimeException( "Cannot drop sole column of table %s", table.name );
        }

        checkModelLogic( table, column.name );
        checkViewDependencies( table );

        for ( LogicalKey key : snapshot.getTableKeys( table.id ) ) {
            if ( key.fieldIds.contains( column.id ) ) {
                if ( snapshot.isPrimaryKey( key.id ) ) {
                    if ( refreshedPkIds.contains( column.id ) ) {
                        throw new GenericRuntimeException( "Cannot drop column '" + column.name + "' because it is part of the primary key." );
                    }
                    continue;
                } else if ( snapshot.isIndex( key.id ) ) {
                    throw new GenericRuntimeException( "Cannot drop column '" + column.name + "' because it is part of the index with the name: '" + snapshot.getIndexes( key ).get( 0 ).name + "'." );
                } else if ( snapshot.isForeignKey( key.id ) ) {
                    if ( refreshedForeignKeyColumnIds.contains( column.id ) ) {
                        throw new GenericRuntimeException( "Cannot drop column '" + column.name + "' because it is part of the foreign key with the name: '" + snapshot.getForeignKeys( key ).get( 0 ).name + "'." );
                    }
                    continue;
                } else if ( snapshot.isConstraint( key.id ) ) {
                    List<LogicalConstraint> constraints = snapshot.getConstraints( key ).stream()
                            .filter( k -> k.keyId == key.id )
                            .toList();
                    if ( !constraints.isEmpty() && constraints.stream().allMatch( k -> k.type == ConstraintType.UNIQUE ) ) {
                        for ( LogicalConstraint c : constraints ) {
                            dropConstraint( statement.getTransaction(), table, c.id );
                        }
                        continue;
                    }
                    throw new GenericRuntimeException( "Cannot drop column '" + column.name + "' because it is part of the constraint with the name: '" + snapshot.getConstraints( key ).get( 0 ).name + "'." );
                }
                throw new GenericRuntimeException( "Ok, strange... Something is going wrong here!" );
            }
        }
    }


    private void deleteColumnFromCatalog( LogicalTable table, Statement statement, LogicalColumn column, List<AllocationColumn> allocationColumns ) {
        LogicalRelationalCatalog logicalCatalog = catalog.getLogicalRel( table.namespaceId );
        for ( AllocationColumn allocationColumn : allocationColumns ) {
            deleteAllocationColumn( table, statement, allocationColumn );
        }

        logicalCatalog.deleteColumn( column.id );
    }


    private void replaceAllocationColumn( List<AllocationColumn> columns, AllocationColumn replacement ) {
        for ( int i = 0; i < columns.size(); i++ ) {
            AllocationColumn column = columns.get( i );
            if ( column.placementId == replacement.placementId && column.columnId == replacement.columnId ) {
                columns.set( i, replacement );
                return;
            }
        }
    }


    private ImmutableList<Long> syncSourcePrimaryKeyForRefresh(
            LogicalTable table,
            List<ExportedColumn> orderedSourceColumns,
            List<LogicalColumn> refreshedLogicalColumns,
            Statement statement ) {

        List<Long> sourcePkIds = getSourcePrimaryKeyIds( orderedSourceColumns, refreshedLogicalColumns );
        List<Long> currentPkIds = getCurrentPrimaryKeyIds( table, catalog.getSnapshot().rel() );

        if ( sourcePkIds.equals( currentPkIds ) ) {
            return ImmutableList.copyOf( sourcePkIds );
        }

        LogicalRelationalCatalog logicalCatalog = catalog.getLogicalRel( table.namespaceId );
        if ( sourcePkIds.isEmpty() ) {
            logicalCatalog.deletePrimaryKey( table.id );
            return ImmutableList.of();
        }

        logicalCatalog.addPrimaryKeyRefresh( table.id, sourcePkIds, statement );
        return ImmutableList.copyOf( sourcePkIds );
    }


    private List<Long> getSourcePrimaryKeyIds( List<ExportedColumn> orderedSourceColumns, List<LogicalColumn> logicalColumns ) {
        Map<String, LogicalColumn> logicalColumnsByName = getLogicalColumnsByName( logicalColumns );

        return orderedSourceColumns.stream()
                .filter( ExportedColumn::primary )
                .map( ExportedColumn::physicalColumnName )
                .map( name -> logicalColumnsByName.get( normalizeIdentifier( name ) ) )
                .filter( Objects::nonNull )
                .map( c -> c.id )
                .toList();
    }


    private List<Long> getCurrentPrimaryKeyIds( LogicalTable table, LogicalRelSnapshot snapshot ) {
        if ( table.primaryKey == null ) {
            return List.of();
        }
        return snapshot.getPrimaryKey( table.primaryKey )
                .map( pk -> List.copyOf( pk.fieldIds ) )
                .orElse( List.of() );
    }


    private String buildPrimaryKeyChangeDescription(
            LogicalTable table,
            List<LogicalColumn> currentLogicalColumns,
            List<ExportedColumn> orderedSourceColumns,
            LogicalRelSnapshot snapshot ) {
        List<Long> sourcePkIds = getSourcePrimaryKeyIds( orderedSourceColumns, currentLogicalColumns );
        List<Long> currentPkIds = getCurrentPrimaryKeyIds( table, snapshot );

        if ( sourcePkIds.equals( currentPkIds ) ) {
            return null;
        }

        return describePrimaryKeyChange( getColumnNames( currentPkIds, snapshot ), getColumnNames( sourcePkIds, snapshot ), "primary key" );
    }


    private String describePrimaryKeyChange( List<String> currentPkColumns, List<String> sourcePkColumns, String keyLabel ) {
        if ( currentPkColumns.equals( sourcePkColumns ) ) {
            return null;
        }

        if ( currentPkColumns.isEmpty() ) {
            return "Added " + keyLabel + ": " + joinNames( sourcePkColumns );
        }
        if ( sourcePkColumns.isEmpty() ) {
            return "Removed " + keyLabel + ": " + joinNames( currentPkColumns );
        }

        return "Changed " + keyLabel + ": " + joinNames( currentPkColumns ) + " -> " + joinNames( sourcePkColumns );
    }


    private List<Long> syncSourceForeignKeysForRefresh(
            LogicalTable table,
            List<ExportedForeignKey> sourceForeignKeys,
            List<LogicalColumn> refreshedLogicalColumns,
            Statement statement,
            Snapshot snapshot,
            AdapterCatalog sourceAdapterCatalog,
            long sourceAdapterId ) {

        List<ForeignKeySignature> sourceSignatures = getSourceForeignKeySignatures(
                sourceForeignKeys,
                refreshedLogicalColumns,
                snapshot,
                sourceAdapterCatalog,
                sourceAdapterId );

        Set<ForeignKeySignature> currentSignatures = snapshot.rel().getForeignKeys( table.id ).stream()
                .map( this::toForeignKeySignature )
                .collect( Collectors.toSet() );

        LogicalRelationalCatalog logicalCatalog = catalog.getLogicalRel( table.namespaceId );
        for ( LogicalForeignKey currentForeignKey : snapshot.rel().getForeignKeys( table.id ) ) {
            if ( sourceSignatures.contains( toForeignKeySignature( currentForeignKey ) ) ) {
                continue;
            }

            deleteForeignKeyForRefresh( table, currentForeignKey, snapshot.rel(), logicalCatalog );
        }

        for ( ForeignKeySignature sourceForeignKey : sourceSignatures ) {
            if ( currentSignatures.contains( sourceForeignKey ) ) {
                continue;
            }

            addForeignKeyForRefresh( table, sourceForeignKey, statement, logicalCatalog );
        }

        return sourceSignatures.stream()
                .flatMap( fk -> fk.columnIds().stream() )
                .distinct()
                .toList();
    }


    private void addForeignKeyForRefresh( LogicalTable table, ForeignKeySignature foreignKey, Statement statement, LogicalRelationalCatalog logicalCatalog ) {
        long keyId = logicalCatalog.addForeignKeyRefresh(
                table.id,
                foreignKey.columnIds(),
                foreignKey.referencedTableId(),
                foreignKey.referencedColumnIds(),
                foreignKey.name(),
                foreignKey.updateRule(),
                foreignKey.deleteRule() );
        logicalCatalog.addConstraint( table.id, foreignKey.name(), keyId, ConstraintType.FOREIGN, statement );
    }


    private List<Long> syncSynchronizedSourceForeignKeysForRefresh(
            LogicalTable table,
            List<ForeignKeySignature> sourceSignatures,
            Statement statement,
            LogicalRelationalCatalog logicalCatalog,
            Snapshot snapshot ) {

        Set<ForeignKeySignature> currentSignatures = snapshot.rel().getForeignKeys( table.id ).stream()
                .map( this::toForeignKeySignature )
                .collect( Collectors.toSet() );
        Set<ForeignKeyIdentity> currentIdentities = currentSignatures.stream()
                .map( this::toForeignKeyIdentity )
                .collect( Collectors.toSet() );
        Set<ForeignKeyIdentity> sourceIdentities = sourceSignatures.stream()
                .map( this::toForeignKeyIdentity )
                .collect( Collectors.toSet() );

        for ( LogicalForeignKey currentForeignKey : snapshot.rel().getForeignKeys( table.id ) ) {
            if ( sourceIdentities.contains( toForeignKeyIdentity( currentForeignKey ) ) ) {
                continue;
            }

            deleteForeignKeyForRefresh( table, currentForeignKey, snapshot.rel(), logicalCatalog );
        }

        for ( ForeignKeySignature sourceForeignKey : sourceSignatures ) {
            if ( currentIdentities.contains( toForeignKeyIdentity( sourceForeignKey ) ) ) {
                continue;
            }

            addForeignKeyForRefresh( table, sourceForeignKey, statement, logicalCatalog );
        }

        return sourceSignatures.stream()
                .flatMap( fk -> fk.columnIds().stream() )
                .distinct()
                .toList();
    }


    private boolean hasChangedForeignKeys(
            LogicalTable table,
            List<ExportedForeignKey> sourceForeignKeys,
            List<LogicalColumn> currentLogicalColumns,
            Snapshot snapshot,
            AdapterCatalog sourceAdapterCatalog,
            long sourceAdapterId ) {

        Set<ForeignKeySignature> sourceSignatures = new HashSet<>( getSourceForeignKeySignatures(
                sourceForeignKeys,
                currentLogicalColumns,
                snapshot,
                sourceAdapterCatalog,
                sourceAdapterId ) );

        Set<ForeignKeySignature> currentSignatures = snapshot.rel().getForeignKeys( table.id ).stream()
                .map( this::toForeignKeySignature )
                .collect( Collectors.toSet() );

        return !sourceSignatures.equals( currentSignatures );
    }


    private List<String> buildForeignKeyChangeDescriptions(
            LogicalTable table,
            List<ExportedForeignKey> sourceForeignKeys,
            List<LogicalColumn> currentLogicalColumns,
            Snapshot snapshot,
            AdapterCatalog sourceAdapterCatalog,
            long sourceAdapterId ) {
        Set<ForeignKeySignature> sourceSignatures = new HashSet<>( getSourceForeignKeySignatures(
                sourceForeignKeys,
                currentLogicalColumns,
                snapshot,
                sourceAdapterCatalog,
                sourceAdapterId ) );

        Set<ForeignKeySignature> currentSignatures = snapshot.rel().getForeignKeys( table.id ).stream()
                .map( this::toForeignKeySignature )
                .collect( Collectors.toSet() );

        List<String> changeDescriptions = new ArrayList<>();

        List<String> addedForeignKeys = sourceSignatures.stream()
                .filter( signature -> !currentSignatures.contains( signature ) )
                .map( signature -> formatForeignKeySignature( signature, snapshot ) )
                .sorted()
                .toList();
        if ( !addedForeignKeys.isEmpty() ) {
            changeDescriptions.add( "Added foreign keys: " + joinNames( addedForeignKeys ) );
        }

        List<String> removedForeignKeys = currentSignatures.stream()
                .filter( signature -> !sourceSignatures.contains( signature ) )
                .map( signature -> formatForeignKeySignature( signature, snapshot ) )
                .sorted()
                .toList();
        if ( !removedForeignKeys.isEmpty() ) {
            changeDescriptions.add( "Removed foreign keys: " + joinNames( removedForeignKeys ) );
        }

        return changeDescriptions;
    }


    private List<String> buildForeignKeyChangeDescriptions(
            LogicalTable table,
            List<ForeignKeySignature> sourceSignatures,
            Snapshot snapshot ) {

        Set<ForeignKeySignature> currentSignatures = snapshot.rel().getForeignKeys( table.id ).stream()
                .map( this::toForeignKeySignature )
                .collect( Collectors.toSet() );
        Set<ForeignKeyIdentity> currentIdentities = currentSignatures.stream()
                .map( this::toForeignKeyIdentity )
                .collect( Collectors.toSet() );
        Set<ForeignKeyIdentity> sourceIdentities = sourceSignatures.stream()
                .map( this::toForeignKeyIdentity )
                .collect( Collectors.toSet() );

        List<String> changeDescriptions = new ArrayList<>();

        List<String> addedForeignKeys = sourceSignatures.stream()
                .filter( signature -> !currentIdentities.contains( toForeignKeyIdentity( signature ) ) )
                .map( signature -> formatForeignKeySignature( signature, snapshot ) )
                .sorted()
                .toList();
        if ( !addedForeignKeys.isEmpty() ) {
            changeDescriptions.add( "Added foreign keys: " + joinNames( addedForeignKeys ) );
        }

        List<String> removedForeignKeys = currentSignatures.stream()
                .filter( signature -> !sourceIdentities.contains( toForeignKeyIdentity( signature ) ) )
                .map( signature -> formatForeignKeySignature( signature, snapshot ) )
                .sorted()
                .toList();
        if ( !removedForeignKeys.isEmpty() ) {
            changeDescriptions.add( "Removed foreign keys: " + joinNames( removedForeignKeys ) );
        }

        return changeDescriptions;
    }


    private SynchronizedForeignKeyRefreshInfo getSynchronizedSourceForeignKeyRefreshInfo(
            List<ExportedForeignKey> sourceForeignKeys,
            List<LogicalColumn> connectedColumns,
            Snapshot snapshot,
            AdapterCatalog sourceAdapterCatalog,
            long sourceAdapterId ) {

        if ( sourceForeignKeys == null || sourceForeignKeys.isEmpty() ) {
            return new SynchronizedForeignKeyRefreshInfo( List.of(), List.of() );
        }

        Map<String, LogicalTable> sourceTablesByPhysicalName = getSourceTablesByPhysicalName( snapshot, sourceAdapterCatalog, sourceAdapterId );
        Map<Long, LogicalTable> connectedTablesBySourceId = snapshot.rel().getTables( null, (Pattern) null ).stream()
                .filter( table -> table.synchronizedSourceEntityId != null )
                .collect( Collectors.toMap( table -> table.synchronizedSourceEntityId, table -> table, ( left, right ) -> left ) );

        List<ForeignKeySignature> signatures = new ArrayList<>();
        List<String> blockedDescriptions = new ArrayList<>();
        for ( ExportedForeignKey sourceForeignKey : sourceForeignKeys ) {
            List<Long> columnIds = getColumnIdsByPhysicalName( sourceForeignKey.physicalColumnNames(), connectedColumns );
            if ( columnIds.size() != sourceForeignKey.physicalColumnNames().size() ) {
                continue;
            }

            LogicalTable referencedSourceTable = findSourceTableByPhysicalName(
                    sourceTablesByPhysicalName,
                    sourceForeignKey.referencedPhysicalSchemaName(),
                    sourceForeignKey.referencedPhysicalTableName() );
            if ( referencedSourceTable == null ) {
                continue;
            }

            LogicalTable referencedConnectedTable = connectedTablesBySourceId.get( referencedSourceTable.id );
            if ( referencedConnectedTable == null ) {
                blockedDescriptions.add( formatBlockedSynchronizedForeignKey( sourceForeignKey, referencedSourceTable ) );
                continue;
            }

            List<LogicalColumn> referencedColumns = sortByPosition( snapshot.rel().getColumns( referencedConnectedTable.id ) );
            List<Long> referencedColumnIds = getColumnIdsByPhysicalName( sourceForeignKey.referencedPhysicalColumnNames(), referencedColumns );
            if ( referencedColumnIds.size() != sourceForeignKey.referencedPhysicalColumnNames().size() ) {
                continue;
            }

            signatures.add( new ForeignKeySignature(
                    normalizeIdentifier( sourceForeignKey.name() ),
                    columnIds,
                    referencedConnectedTable.id,
                    referencedColumnIds,
                    sourceForeignKey.updateRule(),
                    sourceForeignKey.deleteRule() ) );
        }

        return new SynchronizedForeignKeyRefreshInfo( signatures, blockedDescriptions.stream().sorted().toList() );
    }


    private List<ForeignKeySignature> getSourceForeignKeySignatures(
            List<ExportedForeignKey> sourceForeignKeys,
            List<LogicalColumn> logicalColumns,
            Snapshot snapshot,
            AdapterCatalog sourceAdapterCatalog,
            long sourceAdapterId ) {

        return getSourceForeignKeySignatures(
                sourceForeignKeys,
                logicalColumns,
                snapshot,
                getSourceTablesByPhysicalName( snapshot, sourceAdapterCatalog, sourceAdapterId ) );
    }


    private List<ForeignKeySignature> getSourceForeignKeySignatures(
            List<ExportedForeignKey> sourceForeignKeys,
            List<LogicalColumn> logicalColumns,
            Snapshot snapshot,
            Map<String, LogicalTable> sourceTablesByPhysicalName ) {

        if ( sourceForeignKeys == null || sourceForeignKeys.isEmpty() ) {
            return List.of();
        }

        List<ForeignKeySignature> signatures = new ArrayList<>();

        for ( ExportedForeignKey sourceForeignKey : sourceForeignKeys ) {
            List<Long> columnIds = getColumnIdsByPhysicalName( sourceForeignKey.physicalColumnNames(), logicalColumns );
            if ( columnIds.size() != sourceForeignKey.physicalColumnNames().size() ) {
                continue;
            }

            LogicalTable referencedTable = findSourceTableByPhysicalName(
                    sourceTablesByPhysicalName,
                    sourceForeignKey.referencedPhysicalSchemaName(),
                    sourceForeignKey.referencedPhysicalTableName() );
            if ( referencedTable == null ) {
                continue;
            }

            List<LogicalColumn> referencedColumns = sortByPosition( snapshot.rel().getColumns( referencedTable.id ) );
            List<Long> referencedColumnIds = getColumnIdsByPhysicalName( sourceForeignKey.referencedPhysicalColumnNames(), referencedColumns );
            if ( referencedColumnIds.size() != sourceForeignKey.referencedPhysicalColumnNames().size() ) {
                continue;
            }

            signatures.add( new ForeignKeySignature(
                    normalizeIdentifier( sourceForeignKey.name() ),
                    columnIds,
                    referencedTable.id,
                    referencedColumnIds,
                    sourceForeignKey.updateRule(),
                    sourceForeignKey.deleteRule() ) );
        }

        return signatures;
    }


    private Map<String, LogicalTable> getSourceTablesByPhysicalName( Snapshot snapshot, AdapterCatalog sourceAdapterCatalog, long sourceAdapterId ) {
        Map<String, LogicalTable> tablesByPhysicalName = new HashMap<>();
        for ( AllocationEntity allocation : snapshot.alloc().getEntitiesOnAdapter( sourceAdapterId ).orElse( List.of() ) ) {
            Optional<LogicalTable> logicalTable = snapshot.rel().getTable( allocation.logicalId );
            if ( logicalTable.isEmpty() ) {
                continue;
            }

            List<PhysicalEntity> physicalEntities = sourceAdapterCatalog.getPhysicalsFromAllocs( allocation.id );
            if ( physicalEntities == null ) {
                continue;
            }

            for ( PhysicalEntity physicalEntity : physicalEntities ) {
                physicalEntity.unwrap( PhysicalTable.class ).ifPresent( physicalTable -> tablesByPhysicalName.put(
                        toPhysicalTableKey( physicalTable.namespaceName, physicalTable.name ),
                        logicalTable.get() ) );
            }
        }
        return tablesByPhysicalName;
    }


    private Map<String, LogicalColumn> getLogicalColumnsByName( List<LogicalColumn> logicalColumns ) {
        return logicalColumns.stream()
                .collect( Collectors.toMap( c -> normalizeIdentifier( c.name ), c -> c, ( left, right ) -> left ) );
    }


    private List<Long> getColumnIdsByPhysicalName( List<String> physicalColumnNames, List<LogicalColumn> logicalColumns ) {
        Map<String, LogicalColumn> logicalColumnsByName = getLogicalColumnsByName( logicalColumns );
        return physicalColumnNames.stream()
                .map( name -> logicalColumnsByName.get( normalizeIdentifier( name ) ) )
                .filter( Objects::nonNull )
                .map( c -> c.id )
                .toList();
    }


    private void deleteForeignKeyForRefresh( LogicalTable table, LogicalForeignKey foreignKey, LogicalRelSnapshot snapshot, LogicalRelationalCatalog logicalCatalog ) {
        LogicalRelationalCatalog foreignKeyCatalog = catalog.getLogicalRel( foreignKey.namespaceId );
        snapshot.getConstraints( foreignKey.entityId ).stream()
                .filter( constraint -> constraint.type == ConstraintType.FOREIGN )
                .filter( constraint -> constraint.keyId == foreignKey.id )
                .toList()
                .forEach( constraint -> foreignKeyCatalog.deleteConstraint( constraint.id ) );
        foreignKeyCatalog.deleteForeignKeyRefresh( foreignKey.id );
    }


    private List<Long> getCurrentForeignKeyColumnIds( LogicalTable table, LogicalRelSnapshot snapshot ) {
        return snapshot.getForeignKeys( table.id ).stream()
                .flatMap( fk -> fk.fieldIds.stream() )
                .distinct()
                .toList();
    }


    private ForeignKeySignature toForeignKeySignature( LogicalForeignKey foreignKey ) {
        return new ForeignKeySignature(
                normalizeIdentifier( foreignKey.name ),
                List.copyOf( foreignKey.fieldIds ),
                foreignKey.referencedKeyEntityId,
                List.copyOf( foreignKey.referencedKeyFieldIds ),
                foreignKey.updateRule,
                foreignKey.deleteRule );
    }


    private ForeignKeyIdentity toForeignKeyIdentity( LogicalForeignKey foreignKey ) {
        return toForeignKeyIdentity( toForeignKeySignature( foreignKey ) );
    }


    private ForeignKeyIdentity toForeignKeyIdentity( ForeignKeySignature foreignKey ) {
        return new ForeignKeyIdentity(
                foreignKey.columnIds(),
                foreignKey.referencedTableId(),
                foreignKey.referencedColumnIds(),
                foreignKey.updateRule(),
                foreignKey.deleteRule() );
    }


    private String formatBlockedSynchronizedForeignKey( ExportedForeignKey foreignKey, LogicalTable referencedSourceTable ) {
        return "Foreign key " + normalizeIdentifier( foreignKey.name() )
                + " requires synchronized materialization for source table "
                + referencedSourceTable.name
                + ". Materialize that source table first, then refresh this table again.";
    }


    private String formatForeignKeySignature( ForeignKeySignature signature, Snapshot snapshot ) {
        String sourceColumns = joinNames( getColumnNames( signature.columnIds(), snapshot.rel() ) );
        String referencedColumns = joinNames( getColumnNames( signature.referencedColumnIds(), snapshot.rel() ) );
        String referencedTable = snapshot.rel().getTable( signature.referencedTableId() )
                .map( t -> t.name )
                .orElse( String.valueOf( signature.referencedTableId() ) );

        return signature.name() + " (" + sourceColumns + " -> " + referencedTable + "." + referencedColumns + ")";
    }


    private List<String> getColumnNames( List<Long> columnIds, LogicalRelSnapshot snapshot ) {
        return columnIds.stream()
                .map( columnId -> snapshot.getColumn( columnId ).map( c -> c.name ).orElse( String.valueOf( columnId ) ) )
                .toList();
    }


    private String joinNames( List<String> names ) {
        return String.join( ", ", names );
    }


    private boolean hasReorderedColumns( List<LogicalColumn> currentLogicalColumns, List<ExportedColumn> orderedSourceColumns ) {
        Map<String, LogicalColumn> currentLogicalColumnsByName = getLogicalColumnsByName( currentLogicalColumns );

        List<ExportedColumn> existingSourceColumnsInTargetOrder = orderedSourceColumns.stream()
                .filter( c -> currentLogicalColumnsByName.containsKey( normalizeIdentifier( c.physicalColumnName() ) ) )
                .toList();

        for ( int i = 0; i < existingSourceColumnsInTargetOrder.size(); i++ ) {
            LogicalColumn logicalColumn = currentLogicalColumnsByName.get( normalizeIdentifier( existingSourceColumnsInTargetOrder.get( i ).physicalColumnName() ) );
            if ( logicalColumn.position != i + 1 ) {
                return true;
            }
        }
        return false;
    }


    private LogicalTable findSourceTableByPhysicalName( Map<String, LogicalTable> sourceTablesByPhysicalName, String schemaName, String tableName ) {
        LogicalTable exactMatch = sourceTablesByPhysicalName.get( toPhysicalTableKey( schemaName, tableName ) );
        if ( exactMatch != null ) {
            return exactMatch;
        }

        String tableNameSuffix = "." + normalizeIdentifier( tableName );
        List<LogicalTable> tableMatches = sourceTablesByPhysicalName.entrySet().stream()
                .filter( entry -> entry.getKey().endsWith( tableNameSuffix ) )
                .map( Map.Entry::getValue )
                .distinct()
                .toList();
        return tableMatches.size() == 1 ? tableMatches.get( 0 ) : null;
    }


    private boolean hasDifferentType( PhysicalColumn physicalColumn, ExportedColumn sourceColumn ) {
        if ( isTextCompatibleVarchar( physicalColumn.type, physicalColumn.length, sourceColumn.type(), sourceColumn.length() ) ) {
            return physicalColumn.collectionsType != sourceColumn.collectionsType()
                    || !Objects.equals( physicalColumn.scale, sourceColumn.scale() )
                    || !Objects.equals( physicalColumn.dimension, sourceColumn.dimension() )
                    || !Objects.equals( physicalColumn.cardinality, sourceColumn.cardinality() )
                    || physicalColumn.nullable != sourceColumn.nullable();
        }
        return physicalColumn.type != sourceColumn.type()
                || physicalColumn.collectionsType != sourceColumn.collectionsType()
                || !Objects.equals( physicalColumn.length, sourceColumn.length() )
                || !Objects.equals( physicalColumn.scale, sourceColumn.scale() )
                || !Objects.equals( physicalColumn.dimension, sourceColumn.dimension() )
                || !Objects.equals( physicalColumn.cardinality, sourceColumn.cardinality() )
                || physicalColumn.nullable != sourceColumn.nullable();
    }


    private boolean hasDifferentType( LogicalColumn logicalColumn, ExportedColumn sourceColumn ) {
        return hasDifferentValueType( logicalColumn, sourceColumn ) || logicalColumn.nullable != sourceColumn.nullable();
    }


    private boolean hasDifferentValueType( LogicalColumn logicalColumn, ExportedColumn sourceColumn ) {
        if ( isTextCompatibleVarchar( logicalColumn.type, logicalColumn.length, sourceColumn.type(), sourceColumn.length() ) ) {
            return logicalColumn.collectionsType != sourceColumn.collectionsType()
                    || !Objects.equals( logicalColumn.scale, sourceColumn.scale() )
                    || !Objects.equals( logicalColumn.dimension, sourceColumn.dimension() )
                    || !Objects.equals( logicalColumn.cardinality, sourceColumn.cardinality() );
        }
        return logicalColumn.type != sourceColumn.type()
                || logicalColumn.collectionsType != sourceColumn.collectionsType()
                || !Objects.equals( logicalColumn.length, sourceColumn.length() )
                || !Objects.equals( logicalColumn.scale, sourceColumn.scale() )
                || !Objects.equals( logicalColumn.dimension, sourceColumn.dimension() )
                || !Objects.equals( logicalColumn.cardinality, sourceColumn.cardinality() );
    }


    private boolean hasDifferentTypeWithoutNullability( PhysicalColumn physicalColumn, ExportedColumn sourceColumn ) {
        if ( isTextCompatibleVarchar( physicalColumn.type, physicalColumn.length, sourceColumn.type(), sourceColumn.length() ) ) {
            return physicalColumn.collectionsType != sourceColumn.collectionsType()
                    || !Objects.equals( physicalColumn.scale, sourceColumn.scale() )
                    || !Objects.equals( physicalColumn.dimension, sourceColumn.dimension() )
                    || !Objects.equals( physicalColumn.cardinality, sourceColumn.cardinality() );
        }
        return physicalColumn.type != sourceColumn.type()
                || physicalColumn.collectionsType != sourceColumn.collectionsType()
                || !Objects.equals( physicalColumn.length, sourceColumn.length() )
                || !Objects.equals( physicalColumn.scale, sourceColumn.scale() )
                || !Objects.equals( physicalColumn.dimension, sourceColumn.dimension() )
                || !Objects.equals( physicalColumn.cardinality, sourceColumn.cardinality() );
    }


    private boolean hasDifferentTypeWithoutNullability( LogicalColumn logicalColumn, ExportedColumn sourceColumn ) {
        if ( isTextCompatibleVarchar( logicalColumn.type, logicalColumn.length, sourceColumn.type(), sourceColumn.length() ) ) {
            return logicalColumn.collectionsType != sourceColumn.collectionsType()
                    || !Objects.equals( logicalColumn.scale, sourceColumn.scale() )
                    || !Objects.equals( logicalColumn.dimension, sourceColumn.dimension() )
                    || !Objects.equals( logicalColumn.cardinality, sourceColumn.cardinality() );
        }
        return logicalColumn.type != sourceColumn.type()
                || logicalColumn.collectionsType != sourceColumn.collectionsType()
                || !Objects.equals( logicalColumn.length, sourceColumn.length() )
                || !Objects.equals( logicalColumn.scale, sourceColumn.scale() )
                || !Objects.equals( logicalColumn.dimension, sourceColumn.dimension() )
                || !Objects.equals( logicalColumn.cardinality, sourceColumn.cardinality() );
    }


    private boolean hasDifferentNullability( PhysicalColumn physicalColumn, ExportedColumn sourceColumn ) {
        return physicalColumn.nullable != sourceColumn.nullable();
    }


    private boolean hasDifferentNullability( LogicalColumn logicalColumn, ExportedColumn sourceColumn ) {
        return logicalColumn.nullable != sourceColumn.nullable();
    }


    private String formatNullabilityChange( String columnName, boolean currentNullable, boolean sourceNullable ) {
        return columnName + ": " + formatNullability( currentNullable ) + " -> " + formatNullability( sourceNullable );
    }


    private String formatNullability( boolean nullable ) {
        return nullable ? "nullable" : "not nullable";
    }


    private boolean isTextCompatibleVarchar( PolyType currentType, Integer currentLength, PolyType sourceType, Integer sourceLength ) {
        if ( currentType == sourceType ) {
            return currentType == PolyType.VARCHAR && isPostgresTextVarcharLength( currentLength ) && isPostgresTextVarcharLength( sourceLength );
        }
        return isTextType( currentType, currentLength ) && isTextType( sourceType, sourceLength );
    }


    private boolean isTextType( PolyType type, Integer length ) {
        if ( type == PolyType.TEXT ) {
            return true;
        }
        return type == PolyType.VARCHAR && isPostgresTextVarcharLength( length );
    }


    private boolean isPostgresTextVarcharLength( Integer length ) {
        return length != null && length >= POSTGRESQL_TEXT_VARCHAR_PRECISION;
    }


    private void refreshPhysicalSourceTableMetadata(
            LogicalTable table,
            AllocationTable allocationTable,
            String physicalSchema,
            String physicalTable,
            List<LogicalColumn> logicalColumns,
            List<AllocationColumn> allocationColumns,
            List<ExportedColumn> sourceColumns ) {

        DataSource<?> adapter = AdapterManager.getInstance()
                .getSource( allocationTable.adapterId )
                .orElseThrow( () -> new GenericRuntimeException( "No source adapter found for adapter %s", allocationTable.adapterId ) );

        // capture the previous column IDs before physical metadata is replaced
        Set<Long> previousColumnIds = catalog.getAdapterCatalog( allocationTable.adapterId ).orElseThrow()
                .getPhysicalsFromAllocs( allocationTable.id ).stream().map( PhysicalTable.class::cast )
                .flatMap( physical -> physical.columns.stream() ).map( column -> column.id ).collect( Collectors.toSet() );

        // Recreate table in underlying data source
        adapter.createTable(
                null,
                LogicalTableWrapper.of( table, logicalColumns, getSourcePrimaryKeyIds( sourceColumns, logicalColumns ) ),
                AllocationTableWrapper.of( allocationTable, allocationColumns, physicalSchema, physicalTable, getSourcePhysicalColumnNamesById( logicalColumns, sourceColumns ) )
        );

        // keep the existing mapping consistent with refreshed source metadata
        // Remove obsolete rules and add rules for new columns
        // then update the existing mapping
        for ( SchemaMapping mapping : catalog.getSchemaMappings().values() ) {
            if ( mapping.targetEntityId() == table.id ) {
                catalog.updateSchemaMapping( SchemaMappingManager.refreshColumnRules( mapping, logicalColumns, previousColumnIds ) );
            }
        }
    }


    private List<ExportedColumn> findRenamedSourceTableColumns( DataSource<?> sourceAdapter, String sourceSchemaName, String sourceTableName ) {
        String expectedIdentifier = formatSourceTableIdentifier( sourceSchemaName, sourceTableName );
        if ( expectedIdentifier == null ) {
            return List.of();
        }

        return sourceAdapter.asRelationalDataSource().getExportedColumnsFresh().entrySet().stream()
                .filter( entry -> expectedIdentifier.equals( getExportedSourceTableIdentifier( entry ) ) )
                .map( Map.Entry::getValue )
                .findFirst()
                .orElse( List.of() );
    }


    private Map<Long, String> getSourcePhysicalColumnNamesById( List<LogicalColumn> logicalColumns, List<ExportedColumn> sourceColumns ) {
        Map<String, String> sourcePhysicalNames = sourceColumns.stream()
                .collect( Collectors.toMap( c -> normalizeIdentifier( c.physicalColumnName() ), ExportedColumn::physicalColumnName, ( left, right ) -> left ) );
        return logicalColumns.stream()
                .filter( column -> sourcePhysicalNames.containsKey( normalizeIdentifier( column.name ) ) )
                .collect( Collectors.toMap( column -> column.id, column -> sourcePhysicalNames.get( normalizeIdentifier( column.name ) ) ) );
    }


    private int updateAdjacentPositions( LogicalTable catalogTable, LogicalColumn beforeColumn, LogicalColumn afterColumn ) {
        List<LogicalColumn> columns = sortByPosition( catalog.getSnapshot().rel().getColumns( catalogTable.id ) );
        int position = columns.size() + 1;
        if ( beforeColumn != null || afterColumn != null ) {
            if ( beforeColumn != null ) {
                position = beforeColumn.position;
            } else {
                position = afterColumn.position + 1;
            }
            // Update position of the other columns
            for ( int i = columns.size(); i >= position; i-- ) {
                updateColumnPosition( catalogTable, columns.get( i - 1 ), i + 1 );
            }
        }
        return position;
    }


    private void updateColumnPosition( LogicalTable table, LogicalColumn column, int position ) {
        catalog.getLogicalRel( table.namespaceId ).setColumnPosition( column.id, position );
    }


    @Override
    public void createColumn( String columnName, LogicalTable table, String beforeColumnName, String afterColumnName, ColumnTypeInformation type, boolean nullable, PolyValue defaultValue, Statement statement ) {
        checkIfTableModifiable( table );
        columnName = adjustNameIfNeeded( columnName, table.namespaceId );
        // Check if the column either allows null values or has a default value defined.
        if ( defaultValue == null && !nullable ) {
            throw new GenericRuntimeException( "Column is not nullable and does not have a default value defined." );
        }

        if ( catalog.getSnapshot().rel().getColumn( table.id, columnName ).isPresent() ) {
            throw new GenericRuntimeException( "There already exists a column with name %s on table %s", columnName, table.name );
        }
        //
        LogicalColumn beforeColumn;
        beforeColumn = beforeColumnName == null ? null : catalog.getSnapshot().rel().getColumn( table.id, beforeColumnName ).orElseThrow();
        LogicalColumn afterColumn;
        afterColumn = afterColumnName == null ? null : catalog.getSnapshot().rel().getColumn( table.id, afterColumnName ).orElseThrow();

        int position = updateAdjacentPositions( table, beforeColumn, afterColumn );

        LogicalColumn initialAddedColumn = catalog.getLogicalRel( table.namespaceId ).addColumn(
                columnName,
                table.id,
                position,
                type.type(),
                type.collectionType(),
                type.precision(),
                type.scale(),
                type.dimension(),
                type.cardinality(),
                nullable,
                type.elementsNullable(),
                Collation.getDefaultCollation()
        );

        // Add default value
        LogicalColumn addedColumn = addDefaultValue( table.namespaceId, defaultValue, initialAddedColumn );

        // Ask router on which stores this column shall be placed
        List<DataStore<?>> stores = RoutingManager.getInstance().getCreatePlacementStrategy().getDataStoresForNewRelField( addedColumn );

        // Add column on underlying data stores and insert default value
        statement.getTransaction().attachCommitAction( () -> {
            for ( DataStore<?> store : stores ) {
                AllocationPlacement placement = catalog.getSnapshot().alloc().getPlacement( store.getAdapterId(), table.id ).orElseThrow();

                catalog.getAllocRel( table.namespaceId ).addColumn(
                        placement.id,
                        // Will be set later
                        table.id,     // Will be set later
                        addedColumn.id,
                        store.adapterId,
                        PlacementType.AUTOMATIC,
                        catalog.getSnapshot().alloc().getColumns( placement.id ).size() );// we just append it at the end //Not a valid partitionID --> placeholder
                for ( AllocationEntity entity : catalog.getSnapshot().alloc().getAllocsOfPlacement( placement.id ) ) {
                    AdapterManager
                            .getInstance()
                            .getStore( store.getAdapterId() )
                            .orElseThrow()
                            .addColumn( statement.getPrepareContext(), entity.id, addedColumn );
                }
            }
        } );

        catalog.updateSnapshot();
        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void createForeignKey( LogicalTable table, LogicalTable refTable, List<String> columnNames, List<String> refColumnNames, String constraintName, ForeignKeyOption onUpdate, ForeignKeyOption onDelete, Statement statement ) {
        // Make sure that this is a table of type TABLE (and not SOURCE)
        checkIfDdlPossible( table.entityType );
        checkIfDdlPossible( refTable.entityType );
        checkIfTableModifiable( table );

        List<Long> columnIds = new ArrayList<>();
        for ( String columnName : columnNames ) {
            LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();
            columnIds.add( logicalColumn.id );
        }
        List<Long> referencesIds = new ArrayList<>();
        for ( String columnName : refColumnNames ) {
            LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( refTable.id, columnName ).orElseThrow();
            referencesIds.add( logicalColumn.id );
        }
        long keyId = catalog.getLogicalRel( table.namespaceId ).addForeignKey( table.id, columnIds, refTable.id, referencesIds, constraintName, onUpdate, onDelete );
        catalog.getLogicalRel( table.namespaceId ).addConstraint( table.id, ConstraintType.FOREIGN.name(), keyId, ConstraintType.FOREIGN, statement );

        statement.getTransaction().addUsedTable( table );
    }


    @Override
    public void createIndex( LogicalTable table, String indexMethodName, List<String> columnNames, String indexName, boolean isUnique, DataStore<?> location, Statement statement, Map<String, String> options ) throws TransactionException {
        checkIfTableModifiable( table );
        List<Long> columnIds = new ArrayList<>();
        boolean hasVectorColumn = columnNames.stream()
                .map( name -> catalog.getSnapshot().rel().getColumn( table.id, name ).orElseThrow() )
                .anyMatch( col -> col.getAlgDataType( AlgDataTypeFactory.DEFAULT ) instanceof VectorType );

        IndexCategory requestedCategory = IndexCategory.REGULAR;
        if ( indexMethodName != null ) {
            IndexMethodModel aim = IndexManager.getAvailableIndexMethods()
                    .stream()
                    .filter( m -> m.name().equals( indexMethodName ) )
                    .findFirst()
                    .orElse( null );
            if ( aim == null && location != null ) {
                aim = location.getAvailableIndexMethods().stream()
                        .filter( m -> m.name().equals( indexMethodName ) )
                        .findFirst()
                        .orElse( null );
            }
            if ( aim != null ) {
                requestedCategory = aim.category();
            } else if ( hasVectorColumn ) {
                requestedCategory = IndexCategory.VECTOR;
            }
        }
        if ( requestedCategory == IndexCategory.VECTOR && location == null ) {
            throw new GenericRuntimeException( "Vector indexes must be placed on a specific store. Use ON STORE <store_name>." );
        }

        for ( String columnName : columnNames ) {
            LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();
            AlgDataType colType = logicalColumn.getAlgDataType( AlgDataTypeFactory.DEFAULT );
            boolean isVectorColumn = colType instanceof VectorType;
            if ( requestedCategory == IndexCategory.VECTOR && !isVectorColumn ) {
                throw new GenericRuntimeException( "Index method '%s' can only be created on vector columns.", indexMethodName );
            }
            if ( requestedCategory != IndexCategory.VECTOR && isVectorColumn ) {
                throw new GenericRuntimeException( "Standard index methods cannot be created on vector columns. Please use 'hnsw' or 'ivfflat'." );
            }
            if ( requestedCategory == IndexCategory.VECTOR && isVectorColumn && options != null ) {
                String metric = options.get( "metric" );
                if ( metric != null ) {
                    VectorType.ElementType elemType = ((VectorType) colType).getVectorElementType();
                    boolean isBitMetric = metric.equalsIgnoreCase( "HAMMING" ) ||
                            metric.equalsIgnoreCase( "JACCARD" );
                    boolean isBitVector = elemType == VectorType.ElementType.BIT;
                    if ( isBitMetric && !isBitVector ) {
                        throw new GenericRuntimeException(
                                "Metric '%s' is only valid for BIT vector columns, but column '%s' has element type %s.",
                                metric, columnName, elemType );
                    }
                    if ( !isBitMetric && isBitVector ) {
                        throw new GenericRuntimeException(
                                "Metric '%s' is not valid for BIT vector columns. Use HAMMING or JACCARD.",
                                metric, columnName );
                    }
                }
            }
            columnIds.add( logicalColumn.id );
        }

        IndexType type = IndexType.MANUAL;

        // Make sure that this is a table of type TABLE (and not SOURCE)
        if ( table.entityType != EntityType.ENTITY && table.entityType != EntityType.MATERIALIZED_VIEW ) {
            throw new GenericRuntimeException( "It is only possible to add an index to a %s", table.entityType.name() );
        }

        // Check if there is already an index with this name for this table
        if ( catalog.getSnapshot().rel().getIndex( table.id, indexName ).isPresent() ) {
            throw new GenericRuntimeException( "There exist already an index with the name %s", indexName );
        }

        if ( location == null ) {
            if ( RuntimeConfig.DEFAULT_INDEX_PLACEMENT_STRATEGY.getEnum() == DefaultIndexPlacementStrategy.POLYPHENY ) { // Polystore Index
                createPolyphenyIndex( table, indexMethodName, columnNames, indexName, isUnique, statement );
            } else if ( RuntimeConfig.DEFAULT_INDEX_PLACEMENT_STRATEGY.getEnum() == DefaultIndexPlacementStrategy.ONE_DATA_STORE ) {
                if ( indexMethodName != null ) {
                    throw new GenericRuntimeException( "It is not possible to specify a index method if no location has been specified." );
                }
                // Find a storeId that has all required columns
                for ( AllocationPlacement placement : catalog.getSnapshot().alloc().getPlacementsFromLogical( table.id ) ) {
                    boolean hasAllColumns = true;
                    if ( !AdapterManager.getInstance().getStore( placement.adapterId ).orElseThrow().getAvailableIndexMethods().isEmpty() ) {
                        for ( long columnId : columnIds ) {
                            if ( catalog.getSnapshot().alloc().getAlloc( placement.id, columnId ).isEmpty() ) {
                                hasAllColumns = false;
                            }
                        }
                        if ( hasAllColumns ) {
                            location = AdapterManager.getInstance().getStore( placement.adapterId ).orElse( null );
                            break;
                        }
                    }
                }
                if ( location == null ) {
                    throw new GenericRuntimeException( "Unable to create an index on one of the underlying data stores since there is no data storeId that supports indexes and has all required columns!" );
                }
                addDataStoreIndex( table, indexMethodName, indexName, isUnique, location, statement, columnIds, type, options );
            } else if ( RuntimeConfig.DEFAULT_INDEX_PLACEMENT_STRATEGY.getEnum() == DefaultIndexPlacementStrategy.ALL_DATA_STORES ) {
                if ( indexMethodName != null ) {
                    throw new GenericRuntimeException( "It is not possible to specify a index method if no location has been specified." );
                }
                boolean createdAtLeastOne = false;
                for ( AllocationPlacement placement : catalog.getSnapshot().alloc().getPlacementsFromLogical( table.id ) ) {
                    boolean hasAllColumns = true;
                    if ( !AdapterManager.getInstance().getStore( placement.adapterId ).orElseThrow().getAvailableIndexMethods().isEmpty() ) {
                        for ( long columnId : columnIds ) {
                            if ( catalog.getSnapshot().alloc().getColumn( placement.id, columnId ).isEmpty() ) {
                                hasAllColumns = false;
                            }
                        }
                        if ( hasAllColumns ) {
                            DataStore<?> loc = AdapterManager.getInstance().getStore( placement.adapterId ).orElseThrow();
                            String name = indexName + "_" + loc.getUniqueName();
                            String nameSuffix = "";
                            int counter = 0;
                            while ( catalog.getSnapshot().rel().getIndex( table.id, name + nameSuffix ).isPresent() ) {
                                nameSuffix = String.valueOf( counter++ );
                            }
                            addDataStoreIndex( table, indexMethodName, name + nameSuffix, isUnique, loc, statement, columnIds, type, options );
                            createdAtLeastOne = true;
                        }
                    }
                }
                if ( !createdAtLeastOne ) {
                    throw new GenericRuntimeException( "Unable to create an index on one of the underlying data stores since there is no data store that supports indexes and has all required columns!" );
                }
            }
        } else { // Store Index
            addDataStoreIndex( table, indexMethodName, indexName, isUnique, location, statement, columnIds, type, options );
        }
    }


    private void addDataStoreIndex( LogicalTable table, String indexMethodName, String indexName, boolean isUnique, @NotNull DataStore<?> location, Statement statement, List<Long> columnIds, IndexType type, Map<String, String> options ) {

        List<AllocationPartition> partitions = catalog.getSnapshot().alloc().getPartitionsFromLogical( table.id );
        if ( partitions.size() != 1 ) {
            throw new GenericRuntimeException( "It is not possible to create an index on a table with more than one partition." );
        }
        AllocationPlacement placement = catalog.getSnapshot().alloc().getPlacement( location.getAdapterId(), table.id ).orElseThrow();

        AllocationTable alloc = catalog.getSnapshot().alloc().getAlloc( placement.id, partitions.get( 0 ).id ).orElseThrow().unwrapOrThrow( AllocationTable.class );

        if ( !new HashSet<>( alloc.getColumns().stream().map( c -> c.columnId ).toList() ).containsAll( columnIds ) ) {
            throw new GenericRuntimeException( "Not all required columns for this index are placed on this storeId." );
        }

        String method;
        String methodDisplayName;
        if ( indexMethodName != null && !indexMethodName.equalsIgnoreCase( "default" ) ) {
            IndexMethodModel aim = null;
            for ( IndexMethodModel indexMethodModel : location.getAvailableIndexMethods() ) {
                if ( indexMethodModel.name().equals( indexMethodName ) ) {
                    aim = indexMethodModel;
                }
            }
            if ( aim == null ) {
                throw new GenericRuntimeException( "The used Index method is not known." );
            }
            method = aim.name();
            methodDisplayName = aim.displayName();
        } else {
            method = location.getDefaultIndexMethod().name();
            methodDisplayName = location.getDefaultIndexMethod().displayName();
        }

        LogicalIndex index = catalog.getLogicalRel( table.namespaceId ).addIndex(
                table.id,
                columnIds,
                isUnique,
                method,
                methodDisplayName,
                location.getAdapterId(),
                type,
                indexName,
                options );

        String physicalName = location.addIndex(
                statement.getPrepareContext(),
                index,
                alloc );
        catalog.getLogicalRel( table.namespaceId ).setIndexPhysicalName( index.id, physicalName );

    }


    public void createPolyphenyIndex( LogicalTable table, String indexMethodName, List<String> columnNames, String indexName, boolean isUnique, Statement statement ) throws TransactionException {
        indexName = indexName.toLowerCase();
        List<Long> columnIds = new LinkedList<>();
        for ( String columnName : columnNames ) {
            LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();
            columnIds.add( logicalColumn.id );
        }

        IndexType type = IndexType.MANUAL;

        // Make sure that this is a table of type TABLE (and not SOURCE)
        if ( table.entityType != EntityType.ENTITY && table.entityType != EntityType.MATERIALIZED_VIEW ) {
            throw new GenericRuntimeException( "It is only possible to add an index to a %s", table.entityType.name() );
        }

        // Check if there is already an index with this name for this table
        if ( catalog.getSnapshot().rel().getIndex( table.id, indexName ).isPresent() ) {
            throw new GenericRuntimeException( "The already exists an index with this name %s", indexName );
        }

        String method;
        String methodDisplayName;
        if ( indexMethodName != null ) {
            IndexMethodModel aim = null;
            for ( IndexMethodModel indexMethodModel : IndexManager.getAvailableIndexMethods() ) {
                if ( indexMethodModel.name().equals( indexMethodName ) ) {
                    aim = indexMethodModel;
                }
            }
            if ( aim == null ) {
                throw new GenericRuntimeException( "The index method is not known" );
            }
            method = aim.name();
            methodDisplayName = aim.displayName();
        } else {
            method = IndexManager.getDefaultIndexMethod().name();
            methodDisplayName = IndexManager.getDefaultIndexMethod().displayName();
        }

        LogicalIndex index = catalog.getLogicalRel( table.namespaceId ).addIndex(
                table.id,
                columnIds,
                isUnique,
                method,
                methodDisplayName,
                -1,
                type,
                indexName,
                null );

        IndexManager.getInstance().addIndex( index, statement );
    }


    @Override
    public void createAllocationPlacement( LogicalTable table, List<LogicalColumn> newColumns, List<Integer> partitionGroupIds, List<String> partitionGroupNames, DataStore<?> dataStore, Statement statement ) {
        checkIfTableModifiable( table );

        // check if allocation already exists
        if ( catalog.getSnapshot().alloc().getPlacement( dataStore.getAdapterId(), table.id ).isPresent() ) {
            throw new GenericRuntimeException( "The placement does already exist" );
        }

        List<LogicalColumn> adjustedColumns = new ArrayList<>( newColumns );

        // Check if placement includes primary key columns
        LogicalPrimaryKey primaryKey = catalog.getSnapshot().rel().getPrimaryKey( table.primaryKey ).orElseThrow();

        for ( long cId : primaryKey.fieldIds ) {
            if ( newColumns.stream().noneMatch( c -> c.id == cId ) ) {
                adjustedColumns.add( catalog.getSnapshot().rel().getColumn( cId ).orElseThrow() );
            }
        }
        adjustedColumns = adjustedColumns.stream().sorted( Comparator.comparingLong( c -> c.position ) ).toList();

        AllocationPlacement placement = catalog.getAllocRel( table.namespaceId ).addPlacement( table.id, table.namespaceId, dataStore.adapterId );
        PartitionProperty property = catalog.getSnapshot().alloc().getPartitionProperty( table.id ).orElseThrow();

        addAllocationsForPlacement( table.namespaceId, statement, table, placement.id, adjustedColumns, primaryKey.fieldIds, property.partitionIds, dataStore );

        catalog.updateSnapshot();

        List<LogicalColumn> finalColumns = adjustedColumns;
        statement.getTransaction().attachCommitAction( () -> {
            // Copy data to the newly added placements
            DataMigrator dataMigrator = statement.getTransaction().getDataMigrator();
            dataMigrator.copyData( statement.getTransaction(), catalog.getSnapshot().getAdapter( dataStore.getAdapterId() ).orElseThrow(), table, finalColumns, placement );
        } );

        // Reset query plan cache, implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();

    }


    @Override
    public void createPrimaryKey( LogicalTable table, List<String> columnNames, Statement statement ) {
        // Make sure that this is a table of type TABLE (and not SOURCE)
        checkIfDdlPossible( table.entityType );
        checkIfTableModifiable( table );

        checkModelLogic( table );

        LogicalPrimaryKey oldPk = catalog.getSnapshot().rel().getPrimaryKey( table.primaryKey ).orElse( null );

        List<Long> columnIds = new ArrayList<>();
        for ( String columnName : columnNames ) {
            LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();
            columnIds.add( logicalColumn.id );
        }

        if ( oldPk != null && oldPk.key.fieldIds.containsAll( columnIds ) && columnIds.containsAll( oldPk.key.fieldIds ) ) {
            return;
        }

        if ( oldPk != null ) {
            dropConstraint( statement.getTransaction(), table, oldPk.id );
        }

        catalog.getLogicalRel( table.namespaceId ).addPrimaryKey( table.id, columnIds, statement );
        catalog.getLogicalRel( table.namespaceId ).addConstraint( table.id, ConstraintType.PRIMARY.name(), columnIds, ConstraintType.PRIMARY, statement );

        // Add new column placements
        List<AllocationPlacement> placements = catalog.getSnapshot().alloc().getPlacementsFromLogical( table.id );
        for ( AllocationPlacement placement : placements ) {
            List<Long> pColumnIds = catalog.getSnapshot().alloc().getColumns( placement.id ).stream().map( c -> c.columnId ).toList();
            for ( long columnId : columnIds ) {
                if ( !pColumnIds.contains( columnId ) ) {
                    catalog.getAllocRel( table.namespaceId ).addColumn(
                            placement.id,
                            // Will be set later
                            table.id,
                            columnId,
                            placement.adapterId,
                            PlacementType.AUTOMATIC,
                            0 );
                    statement.getTransaction().attachCommitAction( () -> {
                        for ( AllocationPartition partition : catalog.getSnapshot().alloc().getPartitionsFromLogical( table.id ) ) {
                            AllocationEntity entity = catalog.getSnapshot().alloc().getAlloc( placement.id, partition.id ).orElseThrow();
                            AdapterManager.getInstance().getStore( placement.adapterId ).orElseThrow().addColumn(
                                    statement.getPrepareContext(),
                                    entity.id,
                                    catalog.getSnapshot().rel().getColumn( columnId ).orElseThrow() );
                        }
                    } );
                }
            }
        }
        statement.getTransaction().addUsedTable( table );

    }


    @Override
    public void createUniqueConstraint( LogicalTable table, List<String> columnNames, String constraintName, Statement statement ) {
        // Make sure that this is a table of type TABLE (and not SOURCE)
        checkIfDdlPossible( table.entityType );
        checkIfTableModifiable( table );

        checkModelLogic( table, null );

        List<Long> columnIds = new ArrayList<>();
        for ( String columnName : columnNames ) {
            LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();
            columnIds.add( logicalColumn.id );
        }
        catalog.getLogicalRel( table.namespaceId ).addUniqueConstraint( table.id, constraintName, columnIds, statement );
        statement.getTransaction().addUsedTable( table );

    }


    /**
     * Drops a column from a source table based on its column name.
     * <p>
     * This method performs a metadata-only update in the Polypheny catalog and does not trigger
     * a rebuild of the physical table.
     *
     * @param table the table
     * @param columnName the name of the column to drop
     * @param statement used to execute the operation
     */
    @Override
    public void dropColumn( LogicalTable table, String columnName, Statement statement ) {
        var sourceColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();
        SchemaMappingManager.validateSourceColumnRemoval( catalog.getSnapshot(), table.id, sourceColumn.id );
        checkIfTableModifiable( table );
        List<LogicalColumn> columns = catalog.getSnapshot().rel().getColumns( table.id );
        LogicalColumn column = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();
        LogicalRelSnapshot snapshot = catalog.getSnapshot().rel();

        validateDropColumn( table, column, statement, snapshot, columns, getCurrentPrimaryKeyIds( table, snapshot ), getCurrentForeignKeyColumnIds( table, snapshot ) );
        deleteColumnFromCatalog( table, statement, column, catalog.getSnapshot().alloc().getColumnFromLogical( column.id ).orElseThrow() );
        if ( column.position != columns.size() ) {
            // Update position of the other columns
            for ( int i = column.position; i < columns.size(); i++ ) {
                catalog.getLogicalRel( table.namespaceId ).setColumnPosition( columns.get( i ).id, i );
            }
        }

        // Monitor dropColumn for statistics
        prepareMonitoring( statement, Kind.DROP_COLUMN, table, column );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    private void deleteAllocationColumn( LogicalTable table, Statement statement, AllocationColumn allocationColumn ) {
        if ( table.entityType == EntityType.ENTITY ) {
            // we use closure to cache the physical we have to delete later
            List<AllocationEntity> allocsOfPlacement = catalog.getSnapshot().alloc().getAllocsOfPlacement( allocationColumn.placementId );
            statement.getTransaction().attachCommitAction( () -> {
                for ( AllocationEntity allocation : allocsOfPlacement ) {
                    AdapterManager.getInstance().getStore( allocationColumn.adapterId )
                            .orElseThrow()
                            .dropColumn(
                                    statement.getPrepareContext(),
                                    allocation.id,
                                    allocationColumn.columnId );
                }
            } );

        }
        catalog.getAllocRel( table.namespaceId ).deleteColumn( allocationColumn.placementId, allocationColumn.columnId );
    }


    private void checkModelLogic( LogicalTable catalogTable ) {
        if ( catalogTable.dataModel == DataModel.DOCUMENT ) {
            throw new GenericRuntimeException( "Modification operation is not allowed by schema type DOCUMENT" );
        }
    }


    private void checkModelLogic( LogicalTable catalogTable, String columnName ) {
        if ( catalogTable.dataModel == DataModel.DOCUMENT
                && (columnName.equals( DocumentType.DOCUMENT_DATA ) || columnName.equals( DocumentType.DOCUMENT_ID )) ) {
            throw new GenericRuntimeException( "Modification operation is not allowed by schema type DOCUMENT" );
        }
    }


    @Override
    public void dropConstraint( Transaction transaction, LogicalTable table, String constraintName ) {
        LogicalConstraint constraint = catalog.getSnapshot().rel().getConstraint( table.id, constraintName ).orElseThrow();
        dropConstraint( transaction, table, constraint.id );
    }


    @Override
    public void dropConstraint( Transaction transaction, LogicalTable table, long id ) {
        // Make sure that this is a table of type TABLE (and not SOURCE)
        checkIfDdlPossible( table.entityType );
        checkIfTableModifiable( table );

        LogicalConstraint constraint = catalog.getSnapshot().rel().getConstraint( table.id, id ).orElseThrow();

        Supplier<Boolean> stillUsed = () -> getKeyUniqueCount( constraint.keyId ) < 2;
        if ( constraint.type == ConstraintType.UNIQUE && isForeignKey( constraint.key.id ) && stillUsed.get() ) {
            // maybe we delete multiple constraints in this transaction, so we need to check again
            transaction.attachCommitConstraint(
                    stillUsed,
                    "The constraint " + constraint.name + " is used on a key which is referenced by at least one foreign key which requires this key to be unique. Unable to drop unique constraint." );
        }

        catalog.getLogicalRel( table.namespaceId ).deleteConstraint( constraint.id );
    }


    private boolean isForeignKey( long key ) {
        return catalog.getSnapshot().rel().getKeys().stream().filter( k -> k instanceof LogicalForeignKey ).map( k -> (LogicalForeignKey) k ).anyMatch( k -> k.referencedKeyId == key );
    }


    private int getKeyUniqueCount( long keyId ) {
        int count = 0;
        if ( catalog.getSnapshot().rel().getPrimaryKey( keyId ).isPresent() ) {
            count++;
        }

        for ( LogicalConstraint constraint : catalog.getSnapshot().rel().getConstraints().stream().filter( c -> c.keyId == keyId ).toList() ) {
            if ( constraint.type == ConstraintType.UNIQUE ) {
                count++;
            }
        }

        for ( LogicalIndex index : catalog.getSnapshot().rel().getIndexes().stream().filter( i -> i.keyId == keyId ).toList() ) {
            if ( index.unique ) {
                count++;
            }
        }

        return count;
    }


    @Override
    public void dropForeignKey( LogicalTable table, String foreignKeyName ) {
        // Make sure that this is a table of type TABLE (and not SOURCE)
        checkIfDdlPossible( table.entityType );
        checkIfTableModifiable( table );

        LogicalForeignKey foreignKey = catalog.getSnapshot().rel().getForeignKey( table.id, foreignKeyName ).orElseThrow();
        catalog.getLogicalRel( table.namespaceId ).deleteForeignKey( foreignKey.id );
        catalog.getSnapshot().rel().getConstraints( table.id )
                .stream()
                .filter( c -> c.type == ConstraintType.FOREIGN && c.name.equalsIgnoreCase( foreignKeyName ) )
                .forEach( c -> catalog.getLogicalRel( table.namespaceId ).deleteConstraint( c.id ) );
    }


    @Override
    public void dropIndex( LogicalTable table, String indexName, Statement statement ) {
        // Make sure that this is a table of type TABLE (and not SOURCE)
        checkIfDdlPossible( table.entityType );
        checkIfTableModifiable( table );

        LogicalIndex index = catalog.getSnapshot().rel().getIndex( table.id, indexName ).orElseThrow();

        if ( index.location < 0 ) {
            IndexManager.getInstance().deleteIndex( index );
        } else {
            DataStore<?> store = AdapterManager.getInstance().getStore( index.location ).orElseThrow();
            AllocationPlacement placement = catalog.getSnapshot().alloc().getPlacement( store.getAdapterId(), table.id ).orElseThrow();

            statement.getTransaction().attachCommitAction( () -> {
                catalog.getSnapshot().alloc().getAllocsOfPlacement( placement.id ).forEach( allocation -> {
                    store.dropIndex( statement.getPrepareContext(), index, List.of( allocation.id ) );
                } );
            } );
        }

        catalog.getLogicalRel( table.namespaceId ).deleteIndex( index.id );
    }


    @Override
    public void dropPlacement( LogicalTable table, DataStore<?> store, Statement statement ) {
        // Check whether this placement exists
        AllocationPlacement placement = catalog
                .getSnapshot()
                .alloc().getPlacement( store.adapterId, table.id ).orElseThrow();

        if ( !validatePlacementsConstraints( placement, catalog.getSnapshot().alloc().getColumns( placement.id ), List.of() ) ) {
            throw new GenericRuntimeException( "The last placement cannot be deleted" );
        }

        // Drop all indexes on this storeId
        for ( LogicalIndex index : catalog.getSnapshot().rel().getIndexes( table.id, false ) ) {
            if ( index.location == store.getAdapterId() ) {
                if ( index.location < 0 ) {
                    // Delete polystore index
                    IndexManager.getInstance().deleteIndex( index );
                } else {
                    statement.getTransaction().attachCommitAction( () -> {
                        // Delete index on storeId
                        AdapterManager.getInstance().getStore( index.location )
                                .orElseThrow()
                                .dropIndex(
                                        statement.getPrepareContext(),
                                        index, catalog.getSnapshot().alloc().getPartitionsOnDataPlacement( index.location, table.id ) );
                    } );
                }
                // Delete index in catalog
                catalog.getLogicalRel( table.namespaceId ).deleteIndex( index.id );
            }
        }

        for ( AllocationEntity allocation : catalog.getSnapshot().alloc().getAllocsOfPlacement( placement.id ) ) {
            dropAllocation( table.namespaceId, store, statement, allocation.id );
        }

        for ( AllocationColumn column : catalog.getSnapshot().alloc().getColumns( placement.id ) ) {
            catalog.getAllocRel( column.namespaceId ).deleteColumn( column.placementId, column.columnId );
        }

        // remove placement itself
        catalog.getAllocRel( table.namespaceId ).deletePlacement( placement.id );

        // Reset query plan cache, implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    private void dropAllocation( long namespaceId, DataStore<?> store, Statement statement, long allocId ) {
        // Physically delete the data from the storeId
        statement.getTransaction().attachCommitAction( () -> {
            store.dropTable( statement.getPrepareContext(), allocId );
        } );

        catalog.getAllocRel( namespaceId ).deleteAllocation( allocId );
    }


    @Override
    public void dropPrimaryKey( LogicalTable table ) {
        // Make sure that this is a table of type TABLE (and not SOURCE)
        checkIfDdlPossible( table.entityType );
        checkIfTableModifiable( table );
        catalog.getLogicalRel( table.namespaceId ).deletePrimaryKey( table.id );
        catalog.getSnapshot().rel()
                .getConstraints( table.id )
                .stream()
                .filter( c -> c.type == ConstraintType.PRIMARY ).forEach( c -> catalog.getLogicalRel( table.namespaceId ).deleteConstraint( c.id ) );
    }


    @Override
    public void setColumnType( LogicalTable table, String columnName, ColumnTypeInformation type, Statement statement ) {
        // Make sure that this is a table of type TABLE (and not SOURCE)
        checkIfDdlPossible( table.entityType );
        checkIfTableModifiable( table );

        // check if model permits operation
        checkModelLogic( table, columnName );

        LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();

        checkValidType( type );

        catalog.getLogicalRel( table.namespaceId ).setColumnType(
                logicalColumn.id,
                type.type(),
                type.collectionType(),
                type.precision(),
                type.scale(),
                type.dimension(),
                type.cardinality(),
                type.elementsNullable() );
        catalog.updateSnapshot();
        for ( AllocationColumn allocationColumn : catalog.getSnapshot().alloc().getColumnFromLogical( logicalColumn.id ).orElseThrow() ) {
            statement.getTransaction().attachCommitAction( () -> {
                for ( AllocationEntity allocation : catalog.getSnapshot().alloc().getAllocsOfPlacement( allocationColumn.placementId ) ) {
                    AdapterManager.getInstance().getStore( allocationColumn.adapterId )
                            .orElseThrow()
                            .updateColumnType(
                                    statement.getPrepareContext(),
                                    allocation.id,
                                    catalog.getSnapshot().rel().getColumn( logicalColumn.id ).orElseThrow() );
                }
            } );
        }

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void setColumnNullable( LogicalTable table, String columnName, boolean nullable, Statement statement ) {
        LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();

        // Make sure that this is a table of type TABLE (and not SOURCE)
        checkIfDdlPossible( table.entityType );
        checkIfTableModifiable( table );

        // Check if model permits operation
        checkModelLogic( table, columnName );

        // Check that column is not part of a primary key
        if ( catalog.getLogicalRel( table.namespaceId ).getKeys().values().stream().filter( v -> v instanceof LogicalPrimaryKey ).flatMap( v -> v.fieldIds.stream() ).anyMatch( l -> l == logicalColumn.id ) ) {
            throw new GenericRuntimeException( "Primary key cannot be nullable" );
        }

        catalog.getLogicalRel( table.namespaceId ).setNullable( logicalColumn.id, nullable );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void setColumnPosition( LogicalTable table, String columnName, String beforeColumnName, String afterColumnName, Statement statement ) {
        checkIfTableModifiable( table );
        // Check if model permits operation
        checkModelLogic( table, columnName );

        LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();

        int targetPosition;
        LogicalColumn refColumn;
        if ( beforeColumnName != null ) {
            refColumn = catalog.getSnapshot().rel().getColumn( table.id, beforeColumnName ).orElseThrow();
            targetPosition = refColumn.position;
        } else {
            refColumn = catalog.getSnapshot().rel().getColumn( table.id, afterColumnName ).orElseThrow();
            targetPosition = refColumn.position + 1;
        }
        if ( logicalColumn.id == refColumn.id ) {
            throw new GenericRuntimeException( "Same column!" );
        }
        List<LogicalColumn> columns = catalog.getSnapshot().rel().getColumns( table.id );
        if ( targetPosition < logicalColumn.position ) {  // Walk from last column to first column
            for ( int i = columns.size(); i >= 1; i-- ) {
                if ( i < logicalColumn.position && i >= targetPosition ) {
                    catalog.getLogicalRel( table.namespaceId ).setColumnPosition( columns.get( i - 1 ).id, i + 1 );
                } else if ( i == logicalColumn.position ) {
                    catalog.getLogicalRel( table.namespaceId ).setColumnPosition( logicalColumn.id, columns.size() + 1 );
                }
                if ( i == targetPosition ) {
                    catalog.getLogicalRel( table.namespaceId ).setColumnPosition( logicalColumn.id, targetPosition );
                }
            }
        } else if ( targetPosition > logicalColumn.position ) { // Walk from first column to last column
            targetPosition--;
            for ( int i = 1; i <= columns.size(); i++ ) {
                if ( i > logicalColumn.position && i <= targetPosition ) {
                    catalog.getLogicalRel( table.namespaceId ).setColumnPosition( columns.get( i - 1 ).id, i - 1 );
                } else if ( i == logicalColumn.position ) {
                    catalog.getLogicalRel( table.namespaceId ).setColumnPosition( logicalColumn.id, columns.size() + 1 );
                }
                if ( i == targetPosition ) {
                    catalog.getLogicalRel( table.namespaceId ).setColumnPosition( logicalColumn.id, targetPosition );
                }
            }
        }
        // Do nothing

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void setColumnCollation( LogicalTable table, String columnName, Collation collation, Statement statement ) {
        LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();

        // Check if model permits operation
        checkModelLogic( table, columnName );

        // Make sure that this is a table of type TABLE (and not SOURCE)
        checkIfDdlPossible( table.entityType );
        checkIfTableModifiable( table );

        catalog.getLogicalRel( table.namespaceId ).setCollation( logicalColumn.id, collation );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void setDefaultValue( LogicalTable table, String columnName, PolyValue defaultValue, Statement statement ) {
        checkIfTableModifiable( table );
        LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();

        // Check if model permits operation
        checkModelLogic( table, columnName );

        addDefaultValue( table.namespaceId, defaultValue, logicalColumn );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void dropDefaultValue( LogicalTable table, String columnName, Statement statement ) {
        checkIfTableModifiable( table );
        LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();

        // check if model permits operation
        checkModelLogic( table, columnName );

        catalog.getLogicalRel( table.namespaceId ).deleteDefaultValue( logicalColumn.id );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void modifyPlacement( LogicalTable table, List<Long> columns, List<Integer> partitionGroupIds, List<String> partitionGroupNames, DataStore<?> store, Statement statement ) {
        checkIfTableModifiable( table );
        Optional<AllocationPlacement> placementOptional = statement.getDataContext().getSnapshot().alloc().getPlacement( store.getAdapterId(), table.id );
        // Check whether this placement exists
        if ( placementOptional.isEmpty() ) {
            throw new GenericRuntimeException( "The requested placement does not exists" );
        }

        // get current columns on placement
        List<Long> currentColumns = catalog.getSnapshot()
                .alloc()
                .getColumns( placementOptional.get().id )
                .stream()
                .map( c -> c.columnId )
                .toList();

        // all
        List<Long> toRemove = currentColumns
                .stream()
                .filter( c -> !columns.contains( c ) )
                .toList();

        List<Long> toAdd = columns.stream().filter( c -> !currentColumns.contains( c ) ).toList();

        // Check if views are dependent from this
        checkViewDependencies( table );

        // add columns
        for ( long columnId : toAdd ) {
            createColumnPlacement( table, catalog.getSnapshot().rel().getColumn( columnId ).orElseThrow(), store, statement );
        }
        catalog.updateSnapshot();

        // Checks before physically removing of placement that the partition distribution is still valid and sufficient
        dropPlacementColumns( table, toRemove, store, statement, placementOptional.get() );
        catalog.updateSnapshot();

        // Reset query plan cache, implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    private void dropPlacementColumns( LogicalTable table, List<Long> columns, DataStore<?> store, Statement statement, AllocationPlacement placement ) {
        List<AllocationColumn> columnsToRemove = new ArrayList<>();

        LogicalRelSnapshot snapshot = statement.getTransaction().getSnapshot().rel();

        // Identifies which columns need to be removed
        for ( AllocationColumn allocationColumn : catalog.getSnapshot().alloc().getColumns( placement.id ) ) {
            if ( columns.contains( allocationColumn.columnId ) ) {
                checkIndexDependent( table, store, snapshot, allocationColumn );
                // Check whether the column is a primary key column
                LogicalPrimaryKey primaryKey = snapshot.getPrimaryKey( table.primaryKey ).orElseThrow();
                if ( primaryKey.fieldIds.contains( allocationColumn.columnId ) ) {
                    // Check if the placement type is manual. If so, change to automatic
                    if ( allocationColumn.placementType == PlacementType.MANUAL ) {
                        // Make placement manual
                        catalog.getAllocRel( table.namespaceId ).updateColumnPlacementType(
                                store.getAdapterId(),
                                allocationColumn.columnId,
                                PlacementType.AUTOMATIC );
                    }
                } else {
                    // It is not a primary key. Remove the column
                    columnsToRemove.add( allocationColumn );
                }
            }
        }

        if ( !validatePlacementsConstraints( placement, columnsToRemove, List.of() ) ) {
            throw new GenericRuntimeException( "Cannot remove placement as it is the last" );
        }

        // Remove columns physically
        columnsToRemove.forEach( column -> deleteAllocationColumn( table, statement, column ) );
    }


    /**
     * Checks if the planned changes are allowed in terms of placements that need to be present.
     * Each column must be present for all partitions somewhere.
     *
     * @param columnsToBeRemoved columns that shall be removed
     * @param partitionsIdsToBeRemoved partitions that shall be removed
     * @return true if these changes can be made to the data placement, false if not
     */
    public boolean validatePlacementsConstraints( AllocationPlacement placement, List<AllocationColumn> columnsToBeRemoved, List<Long> partitionsIdsToBeRemoved ) {
        if ( (columnsToBeRemoved.isEmpty() && partitionsIdsToBeRemoved.isEmpty()) ) {
            log.warn( "Invoked validation with two empty lists of columns and partitions to be revoked. Is therefore always true..." );
            return true;
        }
        List<Long> columnIdsToRemove = columnsToBeRemoved.stream().map( c -> c.columnId ).toList();

        // TODO @HENNLO Focus on PartitionPlacements that are labeled as UPTODATE nodes. The outdated nodes do not
        //  necessarily need placement constraints

        LogicalTable table = catalog.getSnapshot().rel().getTable( placement.logicalEntityId ).orElseThrow();
        List<AllocationPlacement> dataPlacements = catalog.getSnapshot().alloc().getPlacementsFromLogical( table.id );

        List<LogicalColumn> columns = catalog.getSnapshot().rel().getColumns( table.id );

        // Checks for every column on every DataPlacement if each column is placed with all partitions
        for ( LogicalColumn column : columns ) {
            List<Long> partitionsToBeCheckedForColumn = new ArrayList<>( catalog.getSnapshot().alloc().getPartitionProperty( table.id ).orElseThrow().partitionIds );
            // Check for every column if it has every partition
            for ( AllocationPlacement dataPlacement : dataPlacements ) {
                // Can instantly return because we still have a full placement somewhere
                if ( catalog.getSnapshot().alloc().getColumns( dataPlacement.id ).size() == columns.size() && dataPlacement.adapterId != placement.adapterId ) {
                    return true;
                }

                List<Long> effectiveColumnsOnStore = new ArrayList<>( catalog.getSnapshot().alloc().getColumns( dataPlacement.id ).stream().map( c -> c.columnId ).toList() );
                List<Long> effectivePartitionsOnStore = new ArrayList<>( catalog.getSnapshot().alloc().getPartitionsFromLogical( dataPlacement.logicalEntityId ).stream().map( p -> p.id ).toList() );

                // Remove columns and partitions from storeId to not evaluate them
                if ( dataPlacement.adapterId == placement.adapterId ) {

                    // Skips columns that shall be removed
                    if ( columnIdsToRemove.contains( column.id ) ) {
                        continue;
                    }

                    // Only process those parts that shall be present after change
                    effectiveColumnsOnStore.removeAll( columnIdsToRemove );
                    effectivePartitionsOnStore.removeAll( partitionsIdsToBeRemoved );
                }

                if ( effectiveColumnsOnStore.contains( column.id ) ) {
                    partitionsToBeCheckedForColumn.removeAll( effectivePartitionsOnStore );
                } else {
                    continue;
                }

                // Found all partitions for column, continue with next column
                if ( partitionsToBeCheckedForColumn.isEmpty() ) {
                    break;
                }
            }

            if ( !partitionsToBeCheckedForColumn.isEmpty() ) {
                return false;
            }
        }

        return true;
    }


    @Override
    public void modifyPartitionPlacement( LogicalTable table, List<Long> partitionIds, DataStore<?> store, Statement statement ) {
        long storeId = store.getAdapterId();

        AllocationPlacement placement = catalog.getSnapshot().alloc().getPlacement( storeId, table.id ).orElseThrow();
        List<AllocationEntity> currentAllocs = catalog.getSnapshot().alloc().getAllocsOfPlacement( placement.id );
        List<Long> currentPartitionsId = currentAllocs.stream().map( a -> a.partitionId ).toList();

        // Get PartitionGroups that have been removed
        List<AllocationEntity> removedPartitions = currentAllocs.stream().filter( a -> !partitionIds.contains( a.partitionId ) ).toList();
        List<Long> addedPartitions = partitionIds.stream().filter( id -> !currentPartitionsId.contains( id ) ).toList();

        // Copy the data to the newly added column placements
        DataMigrator dataMigrator = statement.getTransaction().getDataMigrator();
        List<AllocationColumn> allocationColumns = catalog.getSnapshot().alloc().getColumns( placement.id );
        List<LogicalColumn> columns = allocationColumns.stream().map( c -> catalog.getSnapshot().rel().getColumn( c.columnId ).orElseThrow() ).toList();

        if ( !addedPartitions.isEmpty() ) {

            for ( long partitionId : addedPartitions ) {
                AllocationTable allocation = addAllocationTable( table.namespaceId, statement, table, placement.id, partitionId, store, true );
                statement.getTransaction().attachCommitAction( () -> {
                    dataMigrator.copyData( statement.getTransaction(), catalog.getSnapshot().getAdapter( storeId ).orElseThrow(), table, columns, allocation );
                } );
            }

            // Add indexes on this new Partition Placement if there is already an index
            statement.getTransaction().attachCommitAction( () -> {
                for ( LogicalIndex currentIndex : catalog.getSnapshot().rel().getIndexes( table.id, false ) ) {
                    if ( currentIndex.location == storeId ) {
                        store.addIndex( statement.getPrepareContext(), currentIndex, catalog.getSnapshot().alloc().getAllocsOfPlacement( placement.id ).stream().map( a -> a.unwrapOrThrow( AllocationTable.class ) ).toList() );
                    }
                }
            } );

        }

        if ( !removedPartitions.isEmpty() ) {
            //  Remove indexes
            statement.getTransaction().attachCommitAction( () -> {
                for ( LogicalIndex currentIndex : catalog.getSnapshot().rel().getIndexes( table.id, false ) ) {
                    if ( currentIndex.location == storeId ) {
                        store.dropIndex( null, currentIndex, removedPartitions.stream().map( p -> p.partitionId ).toList() );
                    }
                }
            } );

            for ( AllocationEntity removedPartition : removedPartitions ) {
                dropAllocation( table.namespaceId, store, statement, removedPartition.id );
            }

        }
        catalog.updateSnapshot();

        // Reset query plan cache, implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void createColumnPlacement( LogicalTable table, LogicalColumn logicalColumn, DataStore<?> store, Statement statement ) {
        checkIfTableModifiable( table );
        Snapshot snapshot = statement.getTransaction().getSnapshot();
        // Check whether this placement already exists
        Optional<AllocationPlacement> optPlacement = snapshot.alloc().getPlacement( store.getAdapterId(), table.id );

        if ( optPlacement.isEmpty() ) {
            throw new GenericRuntimeException( "The requested placement does not exist" );
        }

        AllocationPlacement placement = optPlacement.orElseThrow();

        Optional<AllocationColumn> optionalColumn = catalog.getSnapshot().alloc().getColumn( placement.id, logicalColumn.id );
        // Make sure that this storeId does not contain a placement of this column
        if ( optionalColumn.isPresent() ) {
            if ( optionalColumn.get().placementType != PlacementType.AUTOMATIC ) {
                throw new GenericRuntimeException( "There already exist a placement" );
            }

            // Make placement manual
            catalog.getAllocRel( table.namespaceId ).updateColumnPlacementType(
                    store.getAdapterId(),
                    logicalColumn.id,
                    PlacementType.MANUAL );

        } else {
            statement.getTransaction().attachCommitAction( () -> {
                // Create column placement
                catalog.getAllocRel( table.namespaceId ).addColumn(
                        placement.id,
                        table.id,
                        logicalColumn.id,
                        store.adapterId,
                        PlacementType.MANUAL,
                        logicalColumn.position );

                for ( AllocationEntity allocation : catalog.getSnapshot().alloc().getAllocsOfPlacement( placement.id ) ) {
                    // Add column on storeId
                    store.addColumn( statement.getPrepareContext(), allocation.id, logicalColumn );
                    // Copy the data to the newly added column placements
                    DataMigrator dataMigrator = statement.getTransaction().getDataMigrator();
                    dataMigrator.copyData(
                            statement.getTransaction(),
                            catalog.getSnapshot().getAdapter( store.getAdapterId() ).orElseThrow(),
                            table,
                            List.of( logicalColumn ),
                            allocation );
                }
            } );


        }

        catalog.updateSnapshot();

        // Reset query plan cache, implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void dropColumnPlacement( LogicalTable table, LogicalColumn column, DataStore<?> store, Statement statement ) {
        checkIfTableModifiable( table );
        Snapshot snapshot = statement.getTransaction().getSnapshot();

        // Check whether this placement even exists
        AllocationPlacement placement = snapshot.alloc().getPlacement( store.getAdapterId(), table.id ).orElseThrow( () -> new GenericRuntimeException( "The placement does not exist" ) );

        // Check whether this storeId actually contains a placement of this column
        AllocationColumn allocationColumn = catalog.getSnapshot().alloc().getColumn( placement.id, column.id ).orElseThrow( () -> new GenericRuntimeException( "The placement does not exist on the storeId" ) );

        // Check whether there are any indexes located on the storeId requiring this column
        for ( LogicalIndex index : catalog.getSnapshot().rel().getIndexes( table.id, false ) ) {
            if ( index.location == store.getAdapterId() && index.key.fieldIds.contains( column.id ) ) {
                throw new GenericRuntimeException( "Cannot remove the column %s, as there is a index %s using it", column, index.name );
            }
        }

        if ( !validatePlacementsConstraints( placement, List.of( allocationColumn ), List.of() ) ) {
            throw new GenericRuntimeException( "Cannot drop the placement as it is the last" );
        }

        // Check whether the column to drop is a primary key
        LogicalPrimaryKey primaryKey = catalog.getSnapshot().rel().getPrimaryKey( table.primaryKey ).orElseThrow();
        if ( primaryKey.fieldIds.contains( column.id ) ) {
            throw new GenericRuntimeException( "Cannot drop primary key" );
        }
        statement.getTransaction().attachCommitAction( () -> {
            for ( AllocationPartition partition : catalog.getSnapshot().alloc().getPartitionsFromLogical( table.id ) ) {
                AllocationEntity allocation = catalog.getSnapshot().alloc().getAlloc( placement.id, partition.id ).orElseThrow();
                // Drop Column on store
                store.dropColumn( statement.getPrepareContext(), allocation.id, column.id );
            }
        } );

        // Drop column placement
        catalog.getAllocRel( table.namespaceId ).deleteColumn( placement.id, column.id );

        catalog.updateSnapshot();

        // Reset query plan cache, implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void renameTable( LogicalTable table, String newTableName, Statement statement ) {
        checkIfTableModifiable( table );
        if ( catalog.getSnapshot().rel().getTable( table.namespaceId, newTableName ).isPresent() ) {
            throw new GenericRuntimeException( "An entity with name %s already exists", newTableName );
        }
        // Check if views are dependent from this view
        checkViewDependencies( table );

        if ( catalog.getSnapshot().getNamespace( table.namespaceId ).orElseThrow().caseSensitive ) {
            newTableName = newTableName.toLowerCase();
        }

        catalog.getLogicalRel( table.namespaceId ).renameTable( table.id, newTableName );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    /**
     * Updates the existing mapping in the catalog.
     A successful commit persists the catalog and publishes the updated snapshot;
     a failure rolls the changes back.
     */
    @Override
    public RelMappingState updateRelMapping( RelMappingUpdate update, Statement statement ) {
        statement.getQueryProcessor().lock( statement );
        synchronized ( catalog ) {
            // load mapping from screen
            RelMappingState state = RelMappingState.load( catalog, update.adapterId(), update.mappingId() );
            // validate mapping
            RelMappingUpdate validated = state.validate( update, catalog.getSnapshot() );
            // apply changes
            runMappingChange( statement, () -> {
                // Rename logical target table and column names in catalog if needed
                applyRelMappingNames( state, validated );
                // update the logical target columns in the catalog
                applyRelMappingColumnTypes( state, validated );
                // change namespace
                moveRelMappingTarget( state, validated.targetNamespaceId(), statement );
                // rename mapping
                SchemaMapping mapping = SchemaMappingManager.renameMapping( state.mapping(), validated.mappingName() );
                var targetColumns = catalog.getLogicalRel( validated.targetNamespaceId() ).getColumns();
                // update schema mapping in catalog
                // After updating source-column rules
                // replace the existing constant rules with the requested constant rules
                mapping = SchemaMappingManager.updateColumnRules( catalog, mapping, validated.columns(), targetColumns, state.physicalTables() );
                var rules = new ArrayList<>( mapping.rules().stream().filter( rule -> !(rule instanceof RelConstantColumnMappingRule) ).toList() );
                rules.addAll( applyRelMappingConstants( state.table().id, validated.targetNamespaceId(), state.constants(), validated.constants() ) );
                Long sourceAllocationId = mapping.sourceAllocationId();
                if ( sourceAllocationId == null && !validated.constants().isEmpty() ) {
                    sourceAllocationId = state.physicalTables().get( 0 ).allocationId;
                }
                catalog.updateSchemaMapping( new SchemaMapping( mapping.id(), mapping.name(), mapping.kind(), mapping.sourceEntityId(), mapping.targetEntityId(),
                        mapping.sourceModel(), mapping.targetModel(), rules, sourceAllocationId, mapping.excludedColumnRules(), mapping.includeEmptyDocuments() ) );
            } );
            return RelMappingState.load( catalog, update.adapterId(), update.mappingId() );
        }
    }


    @Override
    public RelMappingState createRelMapping( long targetEntityId, RelMappingUpdate draft, Statement statement ) {
        statement.getQueryProcessor().lock( statement );
        synchronized ( catalog ) {
            RelMappingState state = RelMappingState.draft( catalog, draft.adapterId(), targetEntityId, draft.existingTargetEntityId(), draft.sourceAllocationId() );
            RelMappingUpdate validated = state.validate( draft, catalog.getSnapshot() );
            long mappingId = IdBuilder.getInstance().getNewMappingId();
            runMappingChange( statement, () -> {
                if ( draft.existingTargetEntityId() == null ) {
                    createRelMappingTarget( mappingId, state, validated, statement );
                } else {
                    attachRelMappingTarget( mappingId, state, validated, statement );
                }
            } );
            return RelMappingState.load( catalog, mappingId );
        }
    }


    @Override
    public void removeMapping( long mappingId, String expectedRevision, Statement statement ) {
        statement.getQueryProcessor().lock( statement );
        synchronized ( catalog ) {
            var mapping = catalog.getSnapshot().mappings().getMapping( mappingId ).orElseThrow( () -> MappingError.Missing.mapping( mappingId ) );
            if ( SchemaMappingManager.isRelToDocumentMapping( mapping ) ) {
                var state = RelToDocumentMappingState.load( catalog, mappingId );
                state.validateRemoval( expectedRevision );
                runMappingChange( statement, () -> removeRelToDocumentMappingTarget( state.collection() ) );
                return;
            }
            switch ( mapping.targetModel() ) {
                case RELATIONAL -> removeRelMapping( mappingId, expectedRevision, statement );
                case DOCUMENT -> removeDocumentMapping( mappingId, expectedRevision, statement );
                case GRAPH -> throw MappingError.Unsupported.models( mapping.id(), mapping.sourceModel(), mapping.targetModel() );
            }
        }
    }


    private void removeRelMapping( long mappingId, String expectedRevision, Statement statement ) {
        var state = RelMappingState.load( catalog, mappingId );
        state.validateRemoval( expectedRevision );
        runMappingChange( statement, () -> removeRelMappingTarget( state ) );
    }


    private void removeDocumentMapping( long mappingId, String expectedRevision, Statement statement ) {
        var state = DocumentMappingState.load( catalog, mappingId );
        state.validateRemoval( expectedRevision );
        runMappingChange( statement, () -> {
            catalog.removeSchemaMapping( mappingId );
            if ( state.fixedTargetEntityId() != null ) {
                var allocation = catalog.getSnapshot().alloc().getFromLogical( state.collection().id ).stream()
                        .filter( a -> a.id == state.physical().allocationId ).findFirst()
                        .orElseThrow( () -> MappingError.Missing.sourceAllocation( mappingId, state.physical().allocationId ) );
                removeDocumentAllocation( allocation );
            } else {
                removeDocumentMappingTarget( state.collection() );
            }
        } );
    }


    @Override
    public DocumentMappingState createDocumentMapping( long sourceEntityId, DocumentMappingUpdate draft, Statement statement ) {
        statement.getQueryProcessor().lock( statement );
        synchronized ( catalog ) {
            Long existingTargetEntityId = draft.existingTargetEntityId();
            var source = DocumentMappingState.draft( catalog, draft.adapterId(), sourceEntityId, draft.sourceAllocationId(), existingTargetEntityId );
            var validated = source.validate( draft, catalog.getSnapshot() );
            long mappingId = IdBuilder.getInstance().getNewMappingId();
            runMappingChange( statement, () -> {
                var allocations = catalog.getAllocDoc( validated.targetNamespaceId() );
                var target = existingTargetEntityId == null
                        ? catalog.getLogicalDoc( validated.targetNamespaceId() ).addCollection( validated.logicalCollectionName(), EntityType.SOURCE, false )
                        : source.collection();
                var partition = existingTargetEntityId == null
                        ? allocations.addPartition( target, PartitionType.NONE, null )
                        : catalog.getSnapshot().alloc().getPartitionsFromLogical( target.id ).get( 0 );
                if ( existingTargetEntityId != null ) {
                    var snapshot = catalog.getSnapshot();
                    for ( var mapping : snapshot.mappings().getMappingsForLogicalEntity( target.id ) ) {
                        if ( mapping.sourceAllocationId() == null ) {
                            var existing = snapshot.alloc().getFromLogical( target.id );
                            if ( existing.size() != 1 ) {
                                throw MappingError.Algebra.sourceBindingsAmbiguous();
                            }
                            catalog.updateSchemaMapping( mapping.withSourceAllocation( existing.get( 0 ).id ) );
                        }
                    }
                }
                var placement = allocations.addPlacement( target, source.adapter().id );
                var allocation = allocations.addAllocation( target, placement.id, partition.id, source.adapter().id );
                var physical = new PhysicalCollection( IdBuilder.getInstance().getNewPhysicalId(), allocation.id,
                        target.id, target.namespaceId, source.physical().name, source.physical().namespaceName, source.adapter().id );
                AdapterManager.getInstance().getAdapter( source.adapter().id ).orElseThrow( () -> MappingError.Missing.adapter( source.adapter().id ) )
                        .restoreCollection( allocation, List.of( physical ), statement.getPrepareContext() );
                catalog.addSchemaMapping( new SchemaMapping( mappingId, validated.mappingName(), MappingKind.PHYSICAL_TO_LOGICAL, null, target.id,
                        DataModel.DOCUMENT, DataModel.DOCUMENT, validated.documentRules().toMappingRules(), allocation.id, Map.of(), validated.documentRules().includeEmptyDocuments() ) );
            } );
            return DocumentMappingState.load( catalog, mappingId );
        }
    }


    @Override
    public DocumentMappingState updateDocumentMapping( DocumentMappingUpdate update, Statement statement ) {
        statement.getQueryProcessor().lock( statement );
        synchronized ( catalog ) {
            var state = DocumentMappingState.load( catalog, update.mappingId() );
            var validated = state.validate( update, catalog.getSnapshot() );
            runMappingChange( statement, () -> {
                if ( state.namespace().id != validated.targetNamespaceId() ) {
                    moveDocumentMappingTarget( state, validated.targetNamespaceId(), validated.logicalCollectionName(), statement );
                } else if ( !state.collection().name.equals( validated.logicalCollectionName() ) ) {
                    catalog.getLogicalDoc( state.namespace().id ).renameCollection( state.collection(), validated.logicalCollectionName() );
                }
                var mapping = state.mapping();
                catalog.updateSchemaMapping( new SchemaMapping( mapping.id(), validated.mappingName(), mapping.kind(), mapping.sourceEntityId(),
                        mapping.targetEntityId(), mapping.sourceModel(), mapping.targetModel(), validated.documentRules().toMappingRules(), mapping.sourceAllocationId(),
                        mapping.excludedColumnRules(), validated.documentRules().includeEmptyDocuments() ) );
            } );
            return DocumentMappingState.load( catalog, update.mappingId() );
        }
    }


    private void moveDocumentMappingTarget( DocumentMappingState state, long namespaceId, String name, Statement statement ) {
        var moved = moveDocumentRoutingTarget( state.collection(), namespaceId, name );
        var physical = state.physical().toBuilder().namespaceId( namespaceId ).build();
        AdapterManager.getInstance().getAdapter( moved.adapterId ).orElseThrow( () -> MappingError.Missing.adapter( moved.adapterId ) )
                .restoreCollection( moved, List.of( physical ), statement.getPrepareContext() );
    }


    private AllocationCollection moveDocumentRoutingTarget( LogicalCollection collection, long namespaceId, String name ) {
        long sourceNamespaceId = collection.namespaceId;
        var snapshot = catalog.getSnapshot();
        if ( snapshot.alloc().getFromLogical( collection.id ).size() != 1 ) {
            throw MappingError.Algebra.sourceBindingsAmbiguous();
        }
        var sourceAlloc = catalog.getAllocDoc( sourceNamespaceId );
        var targetAlloc = catalog.getAllocDoc( namespaceId );

        catalog.getLogicalDoc( sourceNamespaceId ).getCollections().remove( collection.id );
        catalog.getLogicalDoc( namespaceId ).getCollections().put( collection.id, collection.toBuilder().namespaceId( namespaceId ).name( name ).build() );
        for ( var placement : snapshot.alloc().getPlacementsFromLogical( collection.id ) ) {
            sourceAlloc.getPlacements().remove( placement.id );
            targetAlloc.getPlacements().put( placement.id, new AllocationPlacement( placement.id, collection.id, namespaceId, placement.adapterId ) );
        }
        for ( var partition : snapshot.alloc().getPartitionsFromLogical( collection.id ) ) {
            sourceAlloc.getPartitions().remove( partition.id );
            targetAlloc.getPartitions().put( partition.id, new AllocationPartition( partition.id, namespaceId, collection.id, partition.groupId,
                    partition.placementType, partition.name, partition.role, partition.isUnbound, partition.qualifiers, partition.partitionType ) );
        }
        // The mapping state resolves exactly one allocation, and shared targets cannot be moved here.
        var allocation = sourceAlloc.getCollections().remove( snapshot.alloc().getFromLogical( collection.id ).get( 0 ).id );
        var moved = allocation.toBuilder().namespaceId( namespaceId ).build();
        targetAlloc.getCollections().put( moved.id, moved );
        return moved;
    }


    @Override
    public RelToDocumentMappingState createRelToDocumentMapping( RelToDocumentMappingUpdate update, Statement statement ) {
        statement.getQueryProcessor().lock( statement );
        synchronized ( catalog ) {
            if ( update.mappingId() != -1 || update.targetNamespaceId() == null ) {
                throw MappingError.Validation.fields( Map.of( "mappingId", "Create from a draft and choose a document namespace." ) );
            }
            var draft = RelToDocumentMappingState.draft( catalog, update.adapterId(), update.sourceAllocationId(), update.targetNamespaceId() );
            var validated = draft.validate( update, catalog.getSnapshot() );
            long mappingId = IdBuilder.getInstance().getNewMappingId();
            runMappingChange( statement, () -> {
                var target = catalog.getLogicalDoc( validated.targetNamespaceId() ).addCollection( validated.logicalCollectionName(), EntityType.SOURCE, false );
                var allocations = catalog.getAllocDoc( target.namespaceId );
                var partition = allocations.addPartition( target, PartitionType.NONE, null );
                var placement = allocations.addPlacement( target, validated.adapterId() );
                allocations.addAllocation( target, placement.id, partition.id, validated.adapterId() );
                catalog.addSchemaMapping( new SchemaMapping( mappingId, validated.mappingName(), MappingKind.PHYSICAL_TO_LOGICAL, null,
                        target.id, DataModel.RELATIONAL, DataModel.DOCUMENT, validated.toMappingRules(), validated.sourceAllocationId(), Map.of(), true ) );
            } );
            return RelToDocumentMappingState.load( catalog, mappingId );
        }
    }


    @Override
    public RelToDocumentMappingState updateRelToDocumentMapping( RelToDocumentMappingUpdate update, Statement statement ) {
        statement.getQueryProcessor().lock( statement );
        synchronized ( catalog ) {
            var state = RelToDocumentMappingState.load( catalog, update.mappingId() );
            var validated = state.validate( update, catalog.getSnapshot() );
            runMappingChange( statement, () -> {
                if ( validated.targetNamespaceId() != state.namespace().id ) {
                    moveDocumentRoutingTarget( state.collection(), validated.targetNamespaceId(), validated.logicalCollectionName() );
                } else if ( !state.collection().name.equals( validated.logicalCollectionName() ) ) {
                    catalog.getLogicalDoc( state.namespace().id ).renameCollection( state.collection(), validated.logicalCollectionName() );
                }
                var mapping = state.mapping();
                catalog.updateSchemaMapping( new SchemaMapping( mapping.id(), validated.mappingName(), mapping.kind(), null, mapping.targetEntityId(),
                        mapping.sourceModel(), mapping.targetModel(), validated.toMappingRules(), mapping.sourceAllocationId(), Map.of(), true ) );
            } );
            return RelToDocumentMappingState.load( catalog, update.mappingId() );
        }
    }


    private void removeRelToDocumentMappingTarget( LogicalCollection collection ) {
        var snapshot = catalog.getSnapshot();
        var dependencies = SchemaMappingManager.documentDependencies( snapshot, collection.id );
        if ( !dependencies.isEmpty() ) {
            throw MappingError.Conflict.removalBlocked( collection.name, "Dependent objects use this collection.", dependencies );
        }
        catalog.removeSchemaMappingsForEntity( collection.id );
        var allocations = catalog.getAllocDoc( collection.namespaceId );
        for ( var allocation : snapshot.alloc().getFromLogical( collection.id ) ) {
            allocations.removeAllocation( allocation.id );
            allocations.removePlacement( allocation.placementId );
        }
        snapshot.alloc().getPartitionsFromLogical( collection.id ).forEach( partition -> allocations.removePartition( partition.id ) );
        catalog.getLogicalDoc( collection.namespaceId ).deleteCollection( collection.id );
        catalog.updateSnapshot();
    }


    private void removeDocumentMappingTarget( LogicalCollection collection ) {
        var snapshot = catalog.getSnapshot();
        var allocations = catalog.getAllocDoc( collection.namespaceId );
        for ( var allocation : snapshot.alloc().getFromLogical( collection.id ) ) {
            removeDocumentAllocation( allocation );
        }
        snapshot.alloc().getPartitionsFromLogical( collection.id ).forEach( partition -> allocations.removePartition( partition.id ) );
        catalog.getLogicalDoc( collection.namespaceId ).deleteCollection( collection.id );
    }


    private void removeDocumentAllocation( AllocationEntity allocation ) {
        catalog.getAdapterCatalog( allocation.adapterId ).orElseThrow( () -> MappingError.Missing.adapterCatalog( allocation.adapterId ) )
                .removeAllocAndPhysical( allocation.id );
        var allocations = catalog.getAllocDoc( allocation.namespaceId );
        allocations.removeAllocation( allocation.id );
        allocations.removePlacement( allocation.placementId );
    }


    private void removeRelSource( LogicalTable table, AllocationEntity allocation, Statement statement ) {
        var snapshot = catalog.getSnapshot();
        if ( table.entityType == EntityType.SOURCE && snapshot.mappings().getMappingsForLogicalEntity( table.id ).size() > 1 ) {
            catalog.removeSchemaMappingsForAllocation( allocation.id );
            catalog.getAdapterCatalog( allocation.adapterId ).orElseThrow().removeAllocAndPhysical( allocation.id );
            var allocations = catalog.getAllocRel( allocation.namespaceId );
            allocations.deleteAllocation( allocation.id );
            catalog.getSnapshot().alloc().getColumns( allocation.placementId ).forEach( column -> allocations.deleteColumn( allocation.placementId, column.columnId ) );
            allocations.deletePlacement( allocation.placementId );
            catalog.updateSnapshot();
            statement.getQueryProcessor().resetCaches();
            return;
        }

        if ( snapshot.alloc().getPlacementsFromLogical( allocation.logicalId ).size() != 1 ) {
            throw new GenericRuntimeException( "The data source contains tables with more than one placement. This should not happen!" );
        }
        if ( table.entityType != EntityType.SOURCE ) {
            throw new GenericRuntimeException( "Trying to drop a table located on a data source which is not of table type SOURCE. This should not happen!" );
        }

        catalog.removeSchemaMappingsForEntity( table.id );
        var allocations = catalog.getAllocRel( allocation.namespaceId );
        for ( AllocationColumn column : allocation.unwrapOrThrow( AllocationTable.class ).getColumns() ) {
            allocations.deleteColumn( allocation.id, column.columnId );
        }
        allocations.deleteAllocation( allocation.id );

        var relational = catalog.getLogicalRel( allocation.namespaceId );
        relational.deletePrimaryKey( table.id );
        for ( LogicalConstraint constraint : catalog.getSnapshot().rel().getConstraints( table.id ) ) {
            relational.deleteConstraint( constraint.id );
        }
        for ( LogicalKey key : catalog.getSnapshot().rel().getTableKeys( table.id ) ) {
            relational.deleteKey( key.id );
        }
        for ( LogicalColumn column : catalog.getSnapshot().rel().getColumns( allocation.logicalId ) ) {
            relational.deleteColumn( column.id );
        }
        relational.deleteTable( table.id );
        statement.getQueryProcessor().resetCaches();
    }


    private void removeDocumentSource( LogicalCollection collection, AllocationEntity allocation, Statement statement ) {
        var snapshot = catalog.getSnapshot();
        if ( snapshot.mappings().getMappingsForLogicalEntity( collection.id ).size() <= 1 ) {
            dropCollection( collection, statement );
            return;
        }
        catalog.removeSchemaMappingsForAllocation( allocation.id );
        var adapter = AdapterManager.getInstance().getAdapter( allocation.adapterId ).orElseThrow();
        adapter.dropCollection( statement.getPrepareContext(), allocation.unwrapOrThrow( AllocationCollection.class ) );
        removeDocumentAllocation( allocation );
        catalog.updateSnapshot();
        statement.getQueryProcessor().resetCaches();
    }


    private void createRelMappingTarget( long mappingId, RelMappingState source, RelMappingUpdate update, Statement statement ) {
        var relational = catalog.getLogicalRel( update.targetNamespaceId() );
        var allocations = catalog.getAllocRel( update.targetNamespaceId() );
        LogicalTable target = relational.addTable( update.logicalTableName(), EntityType.SOURCE, false );
        var partition = createSinglePartition( target.namespaceId, target ).left;
        var placement = allocations.addPlacement( target.id, target.namespaceId, source.adapter().id );
        // link the new logical table to allocation
        var allocation = allocations.addAllocation( source.adapter().id, placement.id, partition.id, target.id );
        Map<Long, RelMappingUpdate.ColumnUpdate> requested = update.columns().stream().collect( Collectors.toMap( RelMappingUpdate.ColumnUpdate::logicalColumnId, c -> c ) );
        Map<Long, LogicalColumn> targetColumns = new HashMap<>();
        for ( LogicalColumn column : source.columns() ) {
            // create one logical column in the new mapping target
            var field = requested.get( column.id ); // get editor settings for current source column
            PolyType type = Objects.requireNonNullElse( field.targetType(), column.type );
            boolean nullable = Objects.requireNonNullElse( field.targetNullable(), column.nullable );
            var targetColumn = relational.addColumn( field.logicalName(), target.id, column.position, type,
                    column.collectionsType, field.targetType() == null ? column.length : field.targetPrecision(),
                    field.targetType() == null ? column.scale : field.targetScale(),
                    column.dimension, column.cardinality, nullable, column.elementsNullable, column.collation );
            targetColumns.put( column.id, targetColumn );
            allocations.addColumn( placement.id, target.id, targetColumn.id, source.adapter().id, PlacementType.STATIC, column.position );
        }

        PhysicalTable physicalSource = source.physicalTables().get( 0 );
        List<PhysicalColumn> physicalColumns = physicalSource.columns.stream().map( column -> {
            LogicalColumn targetColumn = targetColumns.get( column.id );
            return new PhysicalColumn( targetColumn.id, column.name, targetColumn.name, allocation.id, target.id, source.adapter().id, column.position,
                    column.type, column.collectionsType, column.length, column.scale, column.dimension, column.cardinality,
                    column.nullable, column.elementsNullable, column.collation, column.defaultValue );
        } ).toList();

        // PhysicalTable that tells adapter how to read the source file for the new logical target
        PhysicalTable physicalTarget = new PhysicalTable( IdBuilder.getInstance().getNewPhysicalId(), allocation.id, target.id,
                physicalSource.name, physicalColumns, target.namespaceId, physicalSource.namespaceName, List.of(), source.adapter().id );

        // Register a separate scan of the existing file; no physical source is created or changed.
        AdapterManager.getInstance().getAdapter( source.adapter().id )
                .orElseThrow( () -> MappingError.Missing.adapter( source.adapter().id ) )
                .restoreTable( allocation, List.of( physicalTarget ), statement.getPrepareContext() );

        Map<Long, PhysicalColumn> physicalColumnsById = indexPhysicalColumnsById( physicalColumns );
        // build one mapping rule for each included column
        var rules = update.columns().stream().filter( RelMappingUpdate.ColumnUpdate::included ) // keep fields selected in editor
                .map( column -> {
                    LogicalColumn targetColumn = targetColumns.get( column.logicalColumnId() );
                    return SchemaMappingManager.chooseColumnRule( targetColumn, Stream.of( physicalColumnsById.get( targetColumn.id ) ), column.ruleType(), column.defaultValue(), column.errorAsDefault() );
                } ).collect( Collectors.toCollection( ArrayList::new ) );
        // append constant rules
        rules.addAll( applyRelMappingConstants( target.id, target.namespaceId, List.of(), update.constants() ) );

        // add schema mapping definition to catalog
        // Store allocation.id for every new target
        // This binds the mapping to its allocation so source refresh preserves the target schema.
        catalog.addSchemaMapping( new SchemaMapping( mappingId, update.mappingName(), source.mapping().kind(), null, target.id,
                source.mapping().sourceModel(), source.mapping().targetModel(), rules, allocation.id, Map.of(), true ) );
    }


    private void attachRelMappingTarget( long mappingId, RelMappingState source, RelMappingUpdate update, Statement statement ) {
        var snapshot = catalog.getSnapshot();
        var target = source.table();
        var relational = catalog.getLogicalRel( target.namespaceId );
        var allocations = catalog.getAllocRel( target.namespaceId );
        var partition = snapshot.alloc().getFromLogical( target.id ).get( 0 ).partitionId;
        // Bind the original mapping before adding another independent scan of the source file.
        for ( var mapping : snapshot.mappings().getMappingsForLogicalEntity( target.id ) ) {
            if ( mapping.sourceAllocationId() == null ) {
                var existing = snapshot.alloc().getFromLogical( target.id );
                if ( existing.size() != 1 ) {
                    throw MappingError.Algebra.sourceBindingsAmbiguous();
                }
                catalog.updateSchemaMapping( mapping.withSourceAllocation( existing.get( 0 ).id ) );
            }
        }
        var placement = allocations.addPlacement( target.id, target.namespaceId, source.adapter().id );
        var allocation = allocations.addAllocation( source.adapter().id, placement.id, partition, target.id );
        var targetColumns = snapshot.rel().getColumns( target.id );
        Map<Long, LogicalColumn> selected = new HashMap<>();
        for ( var requested : update.columns() ) {
            if ( requested.included() ) {
                var targetColumn = targetColumns.stream().filter( column -> source.namespace().caseSensitive
                        ? column.name.equals( requested.logicalName() ) : column.name.equalsIgnoreCase( requested.logicalName() ) ).findFirst()
                        .orElseThrow( () -> MappingError.Missing.targetColumn( requested.logicalName() ) );
                selected.put( requested.logicalColumnId(), targetColumn );
                allocations.addColumn( placement.id, target.id, targetColumn.id, source.adapter().id, PlacementType.STATIC, targetColumn.position );
            }
        }
        var physicalSource = source.physicalTables().get( 0 );
        // Preserve the complete physical scan. Excluded source fields remain available without becoming target columns.
        List<PhysicalColumn> physicalColumns = physicalSource.columns.stream().map( column -> selected.containsKey( column.id )
                ? new PhysicalColumn( column.name, target.id, allocation.id, source.adapter().id, column.position, selected.get( column.id ) )
                : new PhysicalColumn( IdBuilder.getInstance().getNewFieldId(), column.name, column.logicalName, allocation.id, target.id,
                        source.adapter().id, column.position, column.type, column.collectionsType, column.length, column.scale,
                        column.dimension, column.cardinality, column.nullable, column.elementsNullable, column.collation, column.defaultValue ) ).toList();
        var physical = new PhysicalTable( IdBuilder.getInstance().getNewPhysicalId(), allocation.id, target.id, physicalSource.name,
                physicalColumns, target.namespaceId, physicalSource.namespaceName, List.of(), source.adapter().id );
        AdapterManager.getInstance().getAdapter( source.adapter().id )
                .orElseThrow( () -> MappingError.Missing.adapter( source.adapter().id ) )
                .restoreTable( allocation, List.of( physical ), statement.getPrepareContext() );
        var rules = targetColumns.stream().map( column -> SchemaMappingManager.defaultColumnRule( column.id ) ).toList();
        catalog.addSchemaMapping( new SchemaMapping( mappingId, update.mappingName(), source.mapping().kind(), null, target.id,
                source.mapping().sourceModel(), source.mapping().targetModel(), rules, allocation.id, Map.of(), true ) );
    }


    /**
     * Make the target constant columns match the requested list and return their mapping rules
     */
    private List<RelConstantColumnMappingRule> applyRelMappingConstants( long tableId, long namespaceId,
            List<RelMappingUpdate.ConstantColumn> previous, List<RelMappingUpdate.ConstantColumn> requested ) {
        var relational = catalog.getLogicalRel( namespaceId );
        var allocations = catalog.getAllocRel( namespaceId );
        var placements = allocations.getPlacements().values().stream().filter( placement -> placement.logicalEntityId == tableId ).toList();
        Set<Long> retained = requested.stream().map( RelMappingUpdate.ConstantColumn::logicalColumnId ).filter( Objects::nonNull ).collect( Collectors.toSet() );
        for ( var constant : previous ) {
            if ( !retained.contains( constant.logicalColumnId() ) ) {
                placements.forEach( placement -> allocations.deleteColumn( placement.id, constant.logicalColumnId() ) );
                relational.deleteColumn( constant.logicalColumnId() );
            }
        }
        int position = relational.getColumns().values().stream().filter( column -> column.tableId == tableId )
                .mapToInt( column -> column.position ).max().orElse( 0 );
        List<RelConstantColumnMappingRule> rules = new ArrayList<>();
        for ( var constant : requested ) {
            LogicalColumn column;
            if ( constant.logicalColumnId() == null ) {
                column = relational.addColumn( constant.logicalName(), tableId, ++position, constant.type(), null,
                        constant.precision(), constant.scale(), null, null, constant.value().isNull(), false, null );
                for ( var placement : placements ) {
                    allocations.addColumn( placement.id, tableId, column.id, placement.adapterId, PlacementType.STATIC, column.position );
                }
            } else {
                column = relational.getColumns().get( constant.logicalColumnId() );
                relational.renameColumn( column.id, constant.logicalName() );
                relational.setColumnType( column.id, constant.type(), null, constant.precision(), constant.scale(), null, null, false );
                relational.setNullable( column.id, constant.value().isNull() );
            }
            rules.add( new RelConstantColumnMappingRule( column.id, constant.value() ) );
        }
        return List.copyOf( rules );
    }


    private void removeRelMappingTarget( RelMappingState state ) {
        var snapshot = catalog.getSnapshot();
        var relational = catalog.getLogicalRel( state.namespace().id );
        var allocations = catalog.getAllocRel( state.namespace().id );
        catalog.removeSchemaMapping( state.mapping().id() );
        boolean shared = snapshot.mappings().getMappingsForLogicalEntity( state.table().id ).size() > 1;
        for ( var allocation : snapshot.alloc().getFromLogical( state.table().id ).stream()
                .filter( allocation -> !shared || java.util.Objects.equals( state.mapping().sourceAllocationId(), allocation.id ) ).toList() ) {
            catalog.getAdapterCatalog( allocation.adapterId )
                    .orElseThrow( () -> MappingError.Missing.adapterCatalog( allocation.adapterId ) ).removeAllocAndPhysical( allocation.id );
            allocations.deleteAllocation( allocation.id );
            if ( shared ) {
                snapshot.alloc().getColumns( allocation.placementId ).forEach( column -> allocations.deleteColumn( allocation.placementId, column.columnId ) );
                allocations.deletePlacement( allocation.placementId );
            }
        }
        if ( shared ) {
            return;
        }
        snapshot.alloc().getPartitionsFromLogical( state.table().id ).forEach( partition -> allocations.deletePartition( partition.id ) );
        snapshot.alloc().getPartitionGroupsFromLogical( state.table().id ).forEach( group -> allocations.deletePartitionGroup( group.id ) );
        for ( var placement : snapshot.alloc().getPlacementsFromLogical( state.table().id ) ) {
            state.columns().forEach( column -> allocations.deleteColumn( placement.id, column.id ) );
            allocations.deletePlacement( placement.id );
        }
        allocations.deleteProperty( state.table().id );
        relational.deletePrimaryKey( state.table().id );
        snapshot.rel().getConstraints( state.table().id ).forEach( constraint -> relational.deleteConstraint( constraint.id ) );
        snapshot.rel().getIndexes( state.table().id, false ).forEach( index -> relational.deleteIndex( index.id ) );
        snapshot.rel().getTableKeys( state.table().id ).forEach( key -> relational.deleteKey( key.id ) );
        state.columns().forEach( column -> relational.deleteColumn( column.id ) );
        relational.deleteTable( state.table().id );
    }


    /**
     * Applies changes to the logical target table and column names. It renames the table in the catalog if its name changed.
     */
    private void applyRelMappingNames( RelMappingState state, RelMappingUpdate update ) {
        var relational = catalog.getLogicalRel( state.namespace().id );
        Adapter<?> adapter = AdapterManager.getInstance().getAdapter( update.adapterId() )
                .orElseThrow( () -> MappingError.Missing.adapter( update.adapterId() ) );
        if ( !state.table().name.equals( update.logicalTableName() ) ) {
            relational.renameTable( state.table().id, update.logicalTableName() );
        }
        for ( var column : update.columns() ) {
            String oldName = state.columns().stream().filter( c -> c.id == column.logicalColumnId() ).findFirst()
                    .orElseThrow( () -> MappingError.Missing.logicalColumn( state.mapping().id(), column.logicalColumnId() ) ).name;
            if ( !oldName.equals( column.logicalName() ) ) {
                relational.renameColumn( column.logicalColumnId(), column.logicalName() );
                adapter.renameLogicalColumn( column.logicalColumnId(), column.logicalName() );
            }
        }
    }


    private void applyRelMappingColumnTypes( RelMappingState state, RelMappingUpdate update ) {
        var relational = catalog.getLogicalRel( state.namespace().id );
        for ( var field : update.columns() ) {
            if ( field.targetType() != null ) {
                LogicalColumn column = relational.getColumns().get( field.logicalColumnId() );
                relational.setColumnType( column.id, field.targetType(), null, field.targetPrecision(), field.targetScale(),
                        null, null, column.elementsNullable );
            }
            if ( field.targetNullable() != null ) {
                relational.setNullable( field.logicalColumnId(), field.targetNullable() );
            }
        }
    }


    private void moveRelMappingTarget( RelMappingState state, long namespaceId, Statement statement ) {
        if ( state.namespace().id == namespaceId ) {
            return;
        }
        var foreignKeys = catalog.getSnapshot().getNamespaces( null ).stream().filter( namespace -> namespace.dataModel == DataModel.RELATIONAL )
                .flatMap( namespace -> catalog.getLogicalRel( namespace.id ).getKeys().values().stream() )
                .filter( LogicalForeignKey.class::isInstance ).map( LogicalForeignKey.class::cast )
                .filter( key -> key.entityId == state.table().id || key.referencedKeyEntityId == state.table().id ).toList();
        if ( !foreignKeys.isEmpty() ) {
            throw MappingError.Conflict.namespaceMoveBlocked( foreignKeys.stream().map( key -> key.name ).toList() );
        }
        var source = catalog.getLogicalRel( state.namespace().id );
        var target = catalog.getLogicalRel( namespaceId );
        var table = source.getTables().remove( state.table().id );
        target.getTables().put( table.id, table.toBuilder().namespaceId( namespaceId ).build() );
        for ( var column : state.columns() ) {
            var current = source.getColumns().remove( column.id );
            target.getColumns().put( column.id, current.toBuilder().namespaceId( namespaceId ).build() );
        }
        for ( var key : source.getKeys().values().stream().filter( key -> key.entityId == table.id ).toList() ) {
            LogicalKey moved = new LogicalGenericKey( key.id, key.entityId, namespaceId, key.fieldIds, key.enforcementTime );
            if ( key instanceof LogicalPrimaryKey ) {
                moved = new LogicalPrimaryKey( moved );
            }
            source.getKeys().remove( key.id );
            target.getKeys().put( key.id, moved );
        }
        for ( var constraint : source.getConstraints().values().stream().filter( constraint -> constraint.key.entityId == table.id ).toList() ) {
            source.getConstraints().remove( constraint.id );
            target.getConstraints().put( constraint.id, new LogicalConstraint( constraint.id, constraint.keyId, constraint.type,
                    constraint.name, target.getKeys().get( constraint.keyId ) ) );
        }
        for ( var index : source.getIndexes().values().stream().filter( index -> index.key.entityId == table.id ).toList() ) {
            source.getIndexes().remove( index.id );
            target.getIndexes().put( index.id, index.toBuilder().key( target.getKeys().get( index.keyId ) ).build() );
        }
        var sourceAlloc = catalog.getAllocRel( state.namespace().id );
        var targetAlloc = catalog.getAllocRel( namespaceId );
        for ( var allocation : sourceAlloc.getTables().values().stream().filter( allocation -> allocation.logicalId == table.id ).toList() ) {
            var moved = allocation.toBuilder().namespaceId( namespaceId ).build();
            sourceAlloc.getTables().remove( allocation.id );
            targetAlloc.getTables().put( allocation.id, moved );
            var adapterCatalog = catalog.getAdapterCatalog( allocation.adapterId )
                    .orElseThrow( () -> MappingError.Missing.adapterCatalog( allocation.adapterId ) );
            var physicals = state.physicalTables().stream().filter( physical -> physical.allocationId == allocation.id )
                    .<PhysicalEntity>map( physical -> {
                        var entity = adapterCatalog.getPhysical( physical.id );
                        if ( entity == null ) {
                            throw MappingError.Missing.physicalMetadata( allocation.id );
                        }
                        if ( !(entity instanceof PhysicalTable registered) ) {
                            throw MappingError.Unsupported.relationalSourceRequired( state.mapping().id(), allocation.id );
                        }
                        return registered.toBuilder().namespaceId( namespaceId ).build();
                    } ).toList();
            // register table through the adapter
            AdapterManager.getInstance().getAdapter( allocation.adapterId )
                    .orElseThrow( () -> MappingError.Missing.adapter( allocation.adapterId ) )
                    .restoreTable( moved, physicals, statement.getPrepareContext() );
        }
        for ( var placement : sourceAlloc.getPlacements().values().stream().filter( placement -> placement.logicalEntityId == table.id ).toList() ) {
            sourceAlloc.getPlacements().remove( placement.id );
            targetAlloc.getPlacements().put( placement.id, new AllocationPlacement( placement.id, table.id, namespaceId, placement.adapterId ) );
            sourceAlloc.getColumns().entrySet().stream().filter( entry -> entry.getValue().placementId == placement.id ).toList().forEach( entry -> {
                sourceAlloc.getColumns().remove( entry.getKey() );
                targetAlloc.getColumns().put( entry.getKey(), entry.getValue() );
            } );
        }
        for ( var partition : sourceAlloc.getPartitions().values().stream().filter( partition -> partition.logicalEntityId == table.id ).toList() ) {
            sourceAlloc.getPartitions().remove( partition.id );
            targetAlloc.getPartitions().put( partition.id, new AllocationPartition( partition.id, namespaceId, table.id, partition.groupId,
                    partition.placementType, partition.name, partition.role, partition.isUnbound, partition.qualifiers, partition.partitionType ) );
        }
        for ( var group : sourceAlloc.getPartitionGroups().values().stream().filter( group -> group.logicalEntityId == table.id ).toList() ) {
            sourceAlloc.getPartitionGroups().remove( group.id );
            targetAlloc.getPartitionGroups().put( group.id, new AllocationPartitionGroup( group.id, group.name, table.id, namespaceId, group.partitionKey, group.isUnbound ) );
        }
        var property = sourceAlloc.getProperties().remove( table.id );
        if ( property != null ) {
            targetAlloc.getProperties().put( table.id, property );
        }
    }


    private void runMappingChange( Statement statement, Runnable change ) {
        try {
            catalog.runCatalogUpdate( () -> {
                change.run();
                statement.getQueryProcessor().resetCaches();
                try {
                    statement.getTransaction().commit();
                } catch ( Exception e ) {
                    try {
                        statement.getTransaction().rollback( "Mapping change failed" );
                    } catch ( Exception rollbackError ) {
                        e.addSuppressed( rollbackError );
                    }
                    if ( e instanceof RuntimeException runtime && MappingException.findCause( e ).isPresent() ) {
                        throw runtime;
                    }
                    throw MappingError.Operation.commitFailed( e );
                }
            } );
        } catch ( RuntimeException e ) {
            statement.getQueryProcessor().resetCaches();
            if ( MappingException.findCause( e ).isPresent() ) {
                throw e;
            }
            throw MappingError.Operation.changeFailed( e );
        }
    }


    @Override
    public void renameCollection( LogicalCollection collection, String newName, Statement statement ) {
        if ( catalog.getSnapshot().rel().getTable( collection.namespaceId, newName ).isPresent() ) {
            throw new GenericRuntimeException( "An entity with name %s already exists", newName );
        }
        // Check if views are dependent from this view
        //checkViewDependencies( collection );

        if ( !catalog.getSnapshot().getNamespace( collection.namespaceId ).orElseThrow().caseSensitive ) {
            newName = newName.toLowerCase();
        }

        catalog.getLogicalDoc( collection.namespaceId ).renameCollection( collection, newName );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void renameColumn( LogicalTable table, String columnName, String newColumnName, Statement statement ) {
        checkIfTableModifiable( table );
        LogicalColumn logicalColumn = catalog.getSnapshot().rel().getColumn( table.id, columnName ).orElseThrow();

        if ( catalog.getSnapshot().rel().getColumn( table.id, newColumnName ).isPresent() ) {
            throw new GenericRuntimeException( "[RenameColumn] There already exists a column with name %s on table %s", newColumnName, logicalColumn.getTableName() );
        }
        // Check if views are dependent from this view
        checkViewDependencies( table );

        catalog.getLogicalRel( table.namespaceId ).renameColumn( logicalColumn.id, newColumnName );

        if ( table.entityType != EntityType.VIEW ) {
            List<AllocationPlacement> placements = catalog.getSnapshot().alloc().getPlacementsOfColumn( logicalColumn.id );
            placements.forEach( p -> AdapterManager.getInstance().getAdapter( p.adapterId ).orElseThrow().renameLogicalColumn( logicalColumn.id, newColumnName ) );
        }

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void createView( String viewName, long namespaceId, AlgNode algNode, AlgCollation algCollation, boolean replace, Statement statement, PlacementType placementType, List<String> projectedColumns, String query, QueryLanguage language ) {
        viewName = adjustNameIfNeeded( viewName, namespaceId );

        if ( catalog.getSnapshot().rel().getTable( namespaceId, viewName ).isPresent() ) {
            if ( replace ) {
                dropView( catalog.getSnapshot().rel().getTable( namespaceId, viewName ).orElseThrow(), statement );
            } else {
                throw new GenericRuntimeException( "There already exists a view with the name %s", viewName );
            }
        }

        AlgDataType fieldList = algNode.getTupleType();

        List<FieldInformation> columns = getViewColumnInformation( projectedColumns, fieldList );

        Map<Long, List<Long>> underlyingTables = new HashMap<>();

        findUnderlyingTablesOfView( algNode, underlyingTables, fieldList );

        // add check if underlying table is of model document -> mql, relational -> sql
        underlyingTables.keySet().forEach( tableId -> checkModelLangCompatibility( language.dataModel(), namespaceId ) );

        LogicalView view = catalog.getLogicalRel( namespaceId ).addView(
                viewName,
                namespaceId,
                false,
                algNode,
                algCollation,
                underlyingTables,
                List.of(),
                fieldList,
                query,
                language
        );

        for ( FieldInformation column : columns ) {
            catalog.getLogicalRel( namespaceId ).addColumn(
                    column.name(),
                    view.id,
                    column.position(),
                    column.typeInformation().type(),
                    column.typeInformation().collectionType(),
                    column.typeInformation().precision(),
                    column.typeInformation().scale(),
                    column.typeInformation().dimension(),
                    column.typeInformation().cardinality(),
                    column.typeInformation().nullable(),
                    column.typeInformation().elementsNullable(),
                    column.collation() );
        }

        catalog.updateSnapshot();
    }


    private String adjustNameIfNeeded( String name, long namespaceId ) {
        if ( !catalog.getSnapshot().getNamespace( namespaceId ).orElseThrow().caseSensitive ) {
            return name.toLowerCase();
        }
        return name;
    }


    @Override
    public void createMaterializedView( String viewName, long namespaceId, AlgRoot algRoot, boolean replace, Statement statement, List<DataStore<?>> stores, PlacementType placementType, List<String> projectedColumns, MaterializedCriteria materializedCriteria, String query, QueryLanguage language, boolean ifNotExists, boolean ordered ) {
        viewName = adjustNameIfNeeded( viewName, namespaceId );

        // Check if there is already a table with this name
        if ( assertEntityExists( namespaceId, viewName, ifNotExists ) ) {
            return;
        }

        if ( stores == null ) {
            // Ask router on which storeId(s) the table should be placed
            stores = RoutingManager.getInstance().getCreatePlacementStrategy().getDataStoresForNewEntity();
        }

        AlgDataType fieldList = algRoot.alg.getTupleType();

        Map<Long, List<Long>> underlyingTables = new HashMap<>();
        Map<Long, List<Long>> underlying = findUnderlyingTablesOfView( algRoot.alg, underlyingTables, fieldList );

        Snapshot snapshot = statement.getTransaction().getSnapshot();
        LogicalRelSnapshot relSnapshot = snapshot.rel();

        // add check if underlying table is of model document -> mql, relational -> sql
        underlying.keySet().forEach( tableId -> checkModelLangCompatibility( language.dataModel(), namespaceId ) );

        if ( materializedCriteria.getCriteriaType() == CriteriaType.UPDATE ) {
            List<EntityType> entityTypes = new ArrayList<>();
            underlying.keySet().forEach( t -> entityTypes.add( relSnapshot.getTable( t ).orElseThrow().entityType ) );
            if ( !(entityTypes.contains( EntityType.ENTITY )) ) {
                throw new GenericRuntimeException( "Not possible to use Materialized View with Update Freshness if underlying table does not include a modifiable table." );
            }
        }

        LogicalMaterializedView view = catalog.getLogicalRel( namespaceId ).addMaterializedView(
                viewName,
                namespaceId,
                algRoot.alg,
                algRoot.collation,
                underlying,
                fieldList,
                materializedCriteria,
                query,
                language,
                ordered
        );

        // Creates a list with all columns, tableId is needed to create the primary key
        List<FieldInformation> fields = getViewColumnInformation( projectedColumns, fieldList, true, view.id );

        Map<String, LogicalColumn> ids = new LinkedHashMap<>();

        for ( FieldInformation field : fields ) {
            ids.put( field.name(), addColumn( namespaceId, field.name(), field.typeInformation(), field.collation(), field.defaultValue(), view.id, field.position() ) );
        }

        // Sets previously created primary key
        long pkId = ids.get( fields.get( fields.size() - 1 ).name() ).id;
        catalog.getLogicalRel( namespaceId ).addPrimaryKey( view.id, List.of( pkId ), statement );
        catalog.getLogicalRel( view.namespaceId ).addConstraint( view.id, ConstraintType.PRIMARY.name(), List.of( pkId ), ConstraintType.PRIMARY, statement );

        AllocationPartitionGroup group = catalog.getAllocRel( namespaceId ).addPartitionGroup( view.id, UNPARTITIONED, namespaceId, PartitionType.NONE, 1, false );
        AllocationPartition partition = catalog.getAllocRel( namespaceId ).addPartition( view.id, namespaceId, group.id, null, false, PlacementType.AUTOMATIC, DataPlacementRole.UP_TO_DATE, null, PartitionType.NONE );

        for ( DataStore<?> store : stores ) {
            AllocationPlacement placement = catalog.getAllocRel( namespaceId ).addPlacement( view.id, namespaceId, store.adapterId );

            addAllocationsForPlacement( namespaceId, statement, view, placement.id, List.copyOf( ids.values() ), List.of( pkId ), List.of( partition.id ), store );
        }
        addBlankPartition( namespaceId, view.id, List.of( group.id ), List.of( partition.id ) );

        catalog.updateSnapshot();

        List<DataStore<?>> finalStores = stores;
        statement.getTransaction().attachCommitAction( () -> {
            // Selected data from tables is added into the newly crated materialized view
            MaterializedViewManager materializedManager = MaterializedViewManager.getInstance();
            materializedManager.addData( statement.getTransaction(), finalStores, algRoot, view );
        } );
    }


    private void checkModelLangCompatibility( DataModel model, long namespaceId ) {
        LogicalNamespace namespace = catalog.getSnapshot().getNamespace( namespaceId ).orElseThrow();
        if ( namespace.dataModel != model ) {
            throw new GenericRuntimeException(
                    "The used language cannot execute schema changing queries on this entity with the data model %s.",
                    namespace.getDataModel() );
        }
    }


    @Override
    public void refreshView( Statement statement, Long materializedId ) {
        MaterializedViewManager materializedManager = MaterializedViewManager.getInstance();
        materializedManager.updateData( statement.getTransaction(), materializedId );
        materializedManager.updateMaterializedTime( materializedId );
    }


    @Override
    public long createGraph( String name, boolean modifiable, @Nullable List<DataStore<?>> stores, boolean ifNotExists, boolean replace, boolean caseSensitive, boolean hidden, Statement statement ) {
        assert !replace : "Graphs cannot be replaced yet.";
        String adjustedName = caseSensitive ? name : name.toLowerCase();

        if ( stores == null ) {
            // Ask router on which storeId(s) the graph should be placed
            stores = RoutingManager.getInstance().getCreatePlacementStrategy().getDataStoresForNewEntity();
        }

        // add general graph
        long graphId = catalog.createNamespace( adjustedName, DataModel.GRAPH, caseSensitive, hidden );

        // add specialized graph
        LogicalGraph logical = catalog.getLogicalGraph( graphId ).addGraph( graphId, adjustedName, modifiable );

        catalog.updateSnapshot();

        AllocationPartition partition = catalog.getAllocGraph( graphId ).addPartition( logical, PartitionType.NONE, "undefined" );

        for ( DataStore<?> store : stores ) {
            AllocationPlacement placement = catalog.getAllocGraph( graphId ).addPlacement( logical, store.adapterId );
            AllocationGraph alloc = catalog.getAllocGraph( graphId ).addAllocation( logical, placement.id, partition.id, store.getAdapterId() );

            store.createGraph( statement.getPrepareContext(), logical, alloc );
        }

        catalog.updateSnapshot();

        return graphId;
    }


    @Override
    public long createGraphPlacement( long graphId, List<DataStore<?>> stores, Statement statement ) {

        LogicalGraph graph = catalog.getSnapshot().graph().getGraph( graphId ).orElseThrow();
        Snapshot snapshot = statement.getTransaction().getSnapshot();

        List<Long> preExistingPlacements = snapshot
                .alloc()
                .getFromLogical( graphId )
                .stream()
                .filter( p -> !stores.stream().map( Adapter::getAdapterId ).toList().contains( p.adapterId ) )
                .map( p -> p.adapterId )
                .toList();

        List<AllocationPartition> partitions = catalog.getSnapshot().alloc().getPartitionsFromLogical( graphId );

        for ( DataStore<?> store : stores ) {
            AllocationPlacement placement = catalog.getAllocGraph( graphId ).addPlacement( graph, store.adapterId );
            AllocationGraph alloc = catalog.getAllocGraph( graphId ).addAllocation( graph, placement.id, partitions.get( 0 ).id, store.getAdapterId() );

            store.createGraph( statement.getPrepareContext(), graph, alloc );

            if ( !preExistingPlacements.isEmpty() ) {
                // Copy the data to the newly added column placements
                DataMigrator dataMigrator = statement.getTransaction().getDataMigrator();
                dataMigrator.copyGraphData( alloc, graph, statement.getTransaction() );
            }

        }

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();

        return graphId;
    }


    @Override
    public void dropGraphPlacement( long graphId, DataStore<?> store, Statement statement ) {
        Optional<AllocationPlacement> optPlacement = statement.getTransaction().getSnapshot().alloc().getPlacement( store.getAdapterId(), graphId );

        if ( optPlacement.isEmpty() ) {
            log.warn( "Store: {} does not have a placement", store.adapterName );
        }

        AllocationPlacement placement = optPlacement.orElseThrow();

        List<AllocationPartition> partitions = statement.getTransaction().getSnapshot().alloc().getPartitionsFromLogical( graphId );

        for ( AllocationPartition partition : partitions ) {
            Optional<AllocationEntity> optAlloc = statement.getTransaction().getSnapshot().alloc().getAlloc( placement.id, partition.id );
            if ( optAlloc.isEmpty() ) {
                // this partition is not placed on this storeId
                continue;
            }
            AllocationGraph alloc = optAlloc.get().unwrapOrThrow( AllocationGraph.class );

            store.dropGraph( statement.getPrepareContext(), alloc );

            catalog.getAllocGraph( graphId ).deleteAllocation( alloc.id );

            catalog.getAllocGraph( graphId ).removePlacement( alloc.placementId );
        }

        statement.getQueryProcessor().resetCaches();

    }


    @Override
    public void createGraphAlias( long graphId, String alias, boolean ifNotExists ) {
        catalog.getLogicalGraph( graphId ).addGraphAlias( graphId, alias, ifNotExists );
    }


    @Override
    public void dropGraphAlias( long graphId, String alias, boolean ifNotExists ) {
        alias = alias.toLowerCase();
        catalog.getLogicalGraph( graphId ).removeGraphAlias( graphId, alias, ifNotExists );
    }


    @Override
    public void replaceGraphAlias( long graphId, String oldAlias, String alias ) {
        alias = alias.toLowerCase();
        oldAlias = oldAlias.toLowerCase();
        catalog.getLogicalGraph( graphId ).removeGraphAlias( graphId, oldAlias, true );
        catalog.getLogicalGraph( graphId ).addGraphAlias( graphId, alias, true );
    }


    @Override
    public void dropGraph( long graphId, boolean ifExists, Statement statement ) {
        Optional<LogicalGraph> optionalGraph = catalog.getSnapshot().graph().getGraph( graphId );

        if ( optionalGraph.isEmpty() ) {
            if ( !ifExists ) {
                throw new GenericRuntimeException( "There exists no graph with id %s", graphId );
            }
            return;
        }
        AllocSnapshot allocSnapshot = catalog.getSnapshot().alloc();
        for ( AllocationEntity alloc : allocSnapshot.getFromLogical( graphId ) ) {
            AdapterManager.getInstance()
                    .getStore( alloc.adapterId )
                    .orElseThrow()
                    .dropGraph( statement.getPrepareContext(), alloc.unwrapOrThrow( AllocationGraph.class ) );
            catalog.getAllocGraph( alloc.namespaceId ).deleteAllocation( alloc.id );
            catalog.getAllocGraph( alloc.namespaceId ).removePlacement( alloc.placementId );
        }

        catalog.getAllocGraph( graphId ).removePartition( catalog.getSnapshot().alloc().getPartitionsFromLogical( graphId ).get( 0 ).id );
        catalog.getLogicalGraph( graphId ).deleteGraph( graphId );

        catalog.dropNamespace( graphId );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    private List<FieldInformation> getViewColumnInformation( List<String> projectedColumns, AlgDataType fieldList ) {
        return getViewColumnInformation( projectedColumns, fieldList, false, 0 );
    }


    private List<FieldInformation> getViewColumnInformation( List<String> projectedColumns, AlgDataType fieldList, boolean addPrimary, long tableId ) {
        List<FieldInformation> columns = new ArrayList<>();

        int position = 1;
        for ( AlgDataTypeField alg : fieldList.getFields() ) {
            AlgDataType type = alg.getType();
            if ( alg.getType().getPolyType() == PolyType.ARRAY ) {
                type = alg.getType().getComponentType();
            }
            String colName = alg.getName();
            if ( projectedColumns != null ) {
                colName = projectedColumns.get( position - 1 );
            }

            columns.add( new FieldInformation(
                    colName.toLowerCase().replaceAll( "[^A-Za-z0-9]", "_" ),
                    new ColumnTypeInformation(
                            type.getPolyType(),
                            alg.getType().getPolyType(),
                            type.getRawPrecision(),
                            type.getScale(),
                            alg.getType().getPolyType() == PolyType.ARRAY ? (int) ((ArrayType) alg.getType()).getDimension() : -1,
                            alg.getType().getPolyType() == PolyType.ARRAY ? (int) ((ArrayType) alg.getType()).getCardinality() : -1,
                            alg.getType().isNullable(),
                            alg.getType().getComponentType() == null
                                    || alg.getType().getComponentType().isNullable() ),
                    Collation.getDefaultCollation(),
                    null,
                    position ) );
            position++;

        }

        if ( addPrimary ) {
            String primaryName = "_matid_" + tableId;
            columns.add( new FieldInformation(
                    primaryName,
                    new ColumnTypeInformation(
                            PolyType.INTEGER,
                            PolyType.INTEGER,
                            -1,
                            -1,
                            -1,
                            -1,
                            false,
                            true ),
                    Collation.getDefaultCollation(),
                    null,
                    position ) );
        }

        return columns;
    }


    private Map<Long, List<Long>> findUnderlyingTablesOfView( AlgNode algNode, Map<Long, List<Long>> underlyingTables, AlgDataType fieldList ) {
        if ( algNode instanceof LogicalRelScan || algNode instanceof LogicalRelViewScan ) {
            List<Long> underlyingColumns = getUnderlyingColumns( algNode, fieldList );
            underlyingTables.put( algNode.getEntity().id, underlyingColumns );
        }
        if ( algNode instanceof BiAlg biAlg ) {
            findUnderlyingTablesOfView( biAlg.getLeft(), underlyingTables, fieldList );
            findUnderlyingTablesOfView( biAlg.getRight(), underlyingTables, fieldList );
        } else if ( algNode instanceof SingleAlg singleAlg ) {
            findUnderlyingTablesOfView( singleAlg.getInput(), underlyingTables, fieldList );
        }
        return underlyingTables;
    }


    private List<Long> getUnderlyingColumns( AlgNode algNode, AlgDataType fieldList ) {
        LogicalTable table = algNode.getEntity().unwrapOrThrow( LogicalTable.class );
        List<LogicalColumn> columns = catalog.getSnapshot().rel().getColumns( table.id );
        List<String> logicalColumnNames = columns.stream().map( c -> c.name ).toList();
        List<Long> underlyingColumns = new ArrayList<>();
        for ( int i = 0; i < columns.size(); i++ ) {
            for ( AlgDataTypeField algDataTypeField : fieldList.getFields() ) {
                String name = logicalColumnNames.get( i );
                if ( algDataTypeField.getName().equals( name ) ) {
                    underlyingColumns.add( columns.get( i ).id );
                }
            }
        }
        return underlyingColumns;
    }


    @Override
    public void createTable( long namespaceId, String name, List<FieldInformation> fields, List<ConstraintInformation> constraints, boolean ifNotExists, @Nullable List<DataStore<?>> stores, PlacementType placementType, Statement statement ) {
        String adjustedName = adjustNameIfNeeded( name, namespaceId );

        // Check if there is already a table with this name
        if ( assertEntityExists( namespaceId, adjustedName, ifNotExists ) ) {
            return;
        }

        if ( stores == null ) {
            // Ask router on which storeId(s) the table should be placed
            stores = RoutingManager.getInstance().getCreatePlacementStrategy().getDataStoresForNewEntity();
        }

        // addLTable
        LogicalTable logical = catalog.getLogicalRel( namespaceId ).addTable(
                adjustedName,
                EntityType.ENTITY,
                true );

        // addLColumns

        Map<String, LogicalColumn> ids = new HashMap<>();
        for ( FieldInformation information : fields ) {
            ids.put( information.name(), addColumn( namespaceId, information.name(), information.typeInformation(), information.collation(), information.defaultValue(), logical.id, information.position() ) );
        }

        List<Long> pkIds = new ArrayList<>();

        // create foreign keys later on
        for ( ConstraintInformation constraint : constraints.stream().filter( c -> c.getType() != ConstraintType.FOREIGN ).toList() ) {
            List<Long> columnIds = constraint.columnNames.stream().map( key -> ids.get( key ).id ).toList();
            createConstraint( constraint, namespaceId, columnIds, logical.id, statement );

            if ( constraint.type == ConstraintType.PRIMARY ) {
                pkIds = columnIds;
            }
        }

        if ( constraints.stream().noneMatch( c -> c.type == ConstraintType.PRIMARY ) ) {
            // no primary was set for now, we attach condition to check on commit
            statement.getTransaction().attachCommitConstraint(
                    () -> logical.primaryKey != null && catalog.getSnapshot().rel().getPrimaryKey( logical.primaryKey ).isPresent(),
                    "No primary key defined for table: " + name );
        }

        // addATable
        AllocationPartition partition = createSinglePartition( namespaceId, logical ).left;

        List<LogicalColumn> columns = ids.values().stream().sorted( Comparator.comparingInt( c -> c.position ) ).toList();

        for ( DataStore<?> store : stores ) {
            AllocationPlacement placement = catalog.getAllocRel( namespaceId ).addPlacement( logical.id, namespaceId, store.adapterId );

            addAllocationsForPlacement( namespaceId, statement, logical, placement.id, columns, pkIds, List.of( partition.id ), store );
        }

        catalog.updateSnapshot();

        constraints.stream().filter( c -> c.getType() == ConstraintType.FOREIGN ).forEach( c -> {
            List<Long> columnIds = c.columnNames.stream().map( key -> ids.get( key ).id ).toList();
            createConstraint( c, namespaceId, columnIds, logical.id, statement );
        } );

        catalog.updateSnapshot();
    }


    @NotNull
    private Pair<AllocationPartition, PartitionProperty> createSinglePartition( long namespaceId, LogicalTable logical ) {
        AllocationPartitionGroup group = catalog.getAllocRel( namespaceId ).addPartitionGroup( logical.id, UNPARTITIONED, namespaceId, PartitionType.NONE, 1, false );
        AllocationPartition partition = catalog.getAllocRel( namespaceId ).addPartition( logical.id, namespaceId, group.id, null, false, PlacementType.AUTOMATIC, DataPlacementRole.REFRESHABLE, null, PartitionType.NONE );
        PartitionProperty property = addBlankPartition( namespaceId, logical.id, List.of( group.id ), List.of( partition.id ) );
        return Pair.of( partition, property );
    }


    @SuppressWarnings("UnusedReturnValue")
    private List<AllocationTable> addAllocationsForPlacement( long namespaceId, Statement statement, LogicalTable logical, long placementId, List<LogicalColumn> lColumns, List<Long> pkIds, List<Long> partitionIds, Adapter<?> adapter ) {
        List<AllocationColumn> columns = new ArrayList<>();
        int i = 0;
        for ( LogicalColumn column : sortByPosition( lColumns ) ) {
            columns.add( catalog.getAllocRel( namespaceId ).addColumn( placementId, logical.id, column.id, adapter.adapterId, PlacementType.AUTOMATIC, i++ ) );
        }

        buildRelationalNamespace( namespaceId, logical, adapter );
        List<AllocationTable> tables = new ArrayList<>();
        for ( Long partitionId : partitionIds ) {
            tables.add( addAllocationTable( namespaceId, statement, logical, placementId, partitionId, adapter, true ) );
        }
        return tables;
    }


    private PartitionProperty addBlankPartition( long namespaceId, long logicalEntityId, List<Long> groupIds, List<Long> partitionIds ) {
        PartitionProperty partitionProperty = PartitionProperty.builder()
                .entityId( logicalEntityId )
                .partitionType( PartitionType.NONE )
                .isPartitioned( false )
                .partitionGroupIds( ImmutableList.copyOf( groupIds ) )
                .partitionIds( ImmutableList.copyOf( partitionIds ) )
                .reliesOnPeriodicChecks( false )
                .build();

        catalog.getAllocRel( namespaceId ).addPartitionProperty( logicalEntityId, partitionProperty );
        return partitionProperty;
    }


    private AllocationTable addAllocationTable( long namespaceId, Statement statement, LogicalTable logical, long placementId, long partitionId, Adapter<?> adapter, boolean postpone ) {
        AllocationTable alloc = catalog.getAllocRel( namespaceId ).addAllocation( adapter.adapterId, placementId, partitionId, logical.id );

        Runnable action = () -> {
            List<AllocationColumn> refreshedAColumns = catalog.getSnapshot().alloc().getColumns( alloc.placementId );
            // we have to fetch them from scratch
            LogicalTable refreshedLogical = catalog.getSnapshot().rel().getTable( logical.id ).orElseThrow();
            List<LogicalColumn> refreshedLColumns = catalog.getSnapshot().rel().getColumns( logical.id );
            catalog.updateSnapshot();
            List<Long> refreshedPks = catalog.getSnapshot().rel().getKey( refreshedLogical.primaryKey ).orElseThrow().fieldIds;
            AllocationTable refreshedAlloc = catalog.getSnapshot().alloc().getAlloc( alloc.placementId, alloc.partitionId ).flatMap( e -> e.unwrap( AllocationTable.class ) ).orElseThrow();

            adapter.createTable( statement.getPrepareContext(), LogicalTableWrapper.of( refreshedLogical, sortByPosition( refreshedLColumns ), refreshedPks ), AllocationTableWrapper.of( refreshedAlloc, refreshedAColumns, null ) );
        };

        if ( postpone ) {
            // normally we want to postpone
            statement.getTransaction().attachCommitAction( action );
        } else {
            // we are already committing currently
            action.run();
        }

        return alloc;
    }


    private void buildRelationalNamespace( long namespaceId, LogicalTable logical, Adapter<?> store ) {
        store.updateNamespace( logical.getNamespaceName(), namespaceId );
    }


    private void buildDocumentNamespace( long namespaceId, LogicalCollection logical, Adapter<?> store ) {
        store.updateNamespace( logical.getNamespaceName(), namespaceId );
    }


    @Override
    public void createCollection( long namespaceId, String name, boolean ifNotExists, List<DataStore<?>> stores, PlacementType placementType, Statement statement ) {
        String adjustedName = adjustNameIfNeeded( name, namespaceId );

        checkModelLangCompatibility( DataModel.DOCUMENT, namespaceId );

        if ( assertEntityExists( namespaceId, adjustedName, ifNotExists ) ) {
            return;
        }

        if ( stores == null ) {
            // Ask router on which storeId(s) the table should be placed
            stores = RoutingManager.getInstance().getCreatePlacementStrategy().getDataStoresForNewEntity();
        }

        // addLTable
        LogicalCollection logical = catalog.getLogicalDoc( namespaceId ).addCollection(
                adjustedName,
                EntityType.ENTITY,
                true );

        AllocationPartition partition = catalog.getAllocDoc( namespaceId ).addPartition( logical, PartitionType.NONE, "undefined" );

        for ( DataStore<?> store : stores ) {
            AllocationPlacement placement = catalog.getAllocDoc( namespaceId ).addPlacement( logical, store.adapterId );
            AllocationCollection alloc = catalog.getAllocDoc( namespaceId ).addAllocation( logical, placement.id, partition.id, store.getAdapterId() );

            store.createCollection( statement.getPrepareContext(), logical, alloc );
        }

        catalog.updateSnapshot();

    }


    private boolean assertEntityExists( long namespaceId, String name, boolean ifNotExists ) {
        Snapshot snapshot = catalog.getSnapshot();
        LogicalNamespace namespace = snapshot.getNamespace( namespaceId ).orElseThrow();
        // Check if there is already an entity with this name
        if ( (namespace.dataModel == DataModel.RELATIONAL && snapshot.rel().getTable( namespaceId, name ).isPresent())
                || (namespace.dataModel == DataModel.DOCUMENT && snapshot.doc().getCollection( namespaceId, name ).isPresent())
                || (namespace.dataModel == DataModel.GRAPH && snapshot.graph().getGraph( namespaceId ).isPresent()) ) {
            if ( ifNotExists ) {
                // It is ok that there is already a table with this name because "IF NOT EXISTS" was specified
                return true;
            } else {
                throw new GenericRuntimeException( "There already exists an entity with the name %s", name );
            }
        }
        return false;
    }


    @Override
    public void dropCollection( LogicalCollection collection, Statement statement ) {
        Snapshot snapshot = catalog.getSnapshot();
        if ( SchemaMappingManager.relToDocumentMapping( snapshot, collection.id ).isPresent() ) {
            removeRelToDocumentMappingTarget( collection );
            statement.getQueryProcessor().resetCaches();
            return;
        }

        var dependencies = SchemaMappingManager.documentDependencies( snapshot, collection.id );
        if ( !dependencies.isEmpty() ) {
            throw MappingError.Conflict.removalBlocked( collection.name, "Dependent objects use this collection.", dependencies );
        }
        catalog.removeSchemaMappingsForEntity( collection.id );

        AdapterManager manager = AdapterManager.getInstance();

        List<AllocationEntity> allocations = snapshot.alloc().getFromLogical( collection.id );
        for ( AllocationEntity allocation : allocations ) {
            manager.getAdapter( allocation.adapterId ).orElseThrow().dropCollection( statement.getPrepareContext(), allocation.unwrapOrThrow( AllocationCollection.class ) );
            catalog.getAdapterCatalog( allocation.adapterId ).ifPresent( adapter -> adapter.removeAllocAndPhysical( allocation.id ) );
            catalog.getAllocDoc( allocation.namespaceId ).removeAllocation( allocation.id );
            catalog.getAllocDoc( allocation.namespaceId ).removePlacement( allocation.placementId );
        }
        catalog.getAllocDoc( collection.namespaceId ).removePartition( snapshot.alloc().getPartitionsFromLogical( collection.id ).get( 0 ).id );
        catalog.getLogicalDoc( collection.namespaceId ).deleteCollection( collection.id );

        catalog.updateSnapshot();
        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void createCollectionPlacement( long namespaceId, String name, List<DataStore<?>> stores, Statement statement ) {
        LogicalCollection collection = catalog.getSnapshot().doc().getCollection( namespaceId, name ).orElseThrow();
        if ( SchemaMappingManager.relToDocumentMapping( catalog.getSnapshot(), collection.id ).isPresent() ) {
            throw MappingError.Unsupported.editor( "The routing placement of a relational-to-document target is fixed." );
        }

        // Initially create DataPlacement containers on every storeId the table should be placed.

        List<Long> preExistingPlacements = catalog.getSnapshot()
                .alloc()
                .getFromLogical( collection.id )
                .stream()
                .filter( p -> !stores.stream().map( Adapter::getAdapterId ).toList().contains( p.adapterId ) )
                .map( p -> p.adapterId )
                .toList();

        List<AllocationPartition> partitions = catalog.getSnapshot().alloc().getPartitionsFromLogical( collection.id );

        for ( DataStore<?> store : stores ) {
            AllocationPlacement placement = catalog.getAllocDoc( collection.namespaceId ).addPlacement( collection, store.adapterId );
            AllocationCollection alloc = catalog.getAllocDoc( collection.namespaceId ).addAllocation(
                    collection,
                    placement.id,
                    partitions.get( 0 ).id,
                    store.getAdapterId() );

            store.createCollection( statement.getPrepareContext(), collection, alloc );

            catalog.updateSnapshot();

            if ( !preExistingPlacements.isEmpty() ) {
                // Copy the data to the newly added column placements
                DataMigrator dataMigrator = statement.getTransaction().getDataMigrator();
                dataMigrator.copyDocData( alloc, collection, statement.getTransaction() );
            }
        }
    }


    @Override
    public void dropCollectionPlacement( long namespaceId, LogicalCollection collection, List<DataStore<?>> dataStores, Statement statement ) {
        if ( SchemaMappingManager.relToDocumentMapping( catalog.getSnapshot(), collection.id ).isPresent() ) {
            throw MappingError.Unsupported.editor( "Remove the relational-to-document mapping or collection instead of its routing placement." );
        }
        for ( DataStore<?> store : dataStores ) {

            AllocationPlacement placement = catalog.getSnapshot().alloc().getPlacement( store.getAdapterId(), collection.id ).orElseThrow();

            for ( AllocationPartition partition : catalog.getSnapshot().alloc().getPartitionsFromLogical( collection.id ) ) {
                Optional<AllocationEntity> optAlloc = catalog.getSnapshot().alloc().getAlloc( placement.id, partition.id );
                if ( optAlloc.isEmpty() ) {
                    // this partition is not placed on this storeId
                    continue;
                }
                AllocationCollection alloc = optAlloc.get().unwrapOrThrow( AllocationCollection.class );

                store.dropCollection( statement.getPrepareContext(), alloc );

                catalog.getAllocDoc( namespaceId ).removeAllocation( alloc.id );

                catalog.getAllocDoc( namespaceId ).removePlacement( alloc.placementId );
            }

        }

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();

    }


    @Override
    public void createTablePartition( PartitionInformation partitionInfo, List<DataStore<?>> stores, Statement statement ) throws TransactionException {
        Snapshot snapshot = statement.getTransaction().getSnapshot();
        PartitionProperty initialProperty = snapshot.alloc().getPartitionProperty( partitionInfo.table.id ).orElseThrow();
        Pair<List<AllocationPartition>, PartitionProperty> result = addGroupsAndPartitions( partitionInfo, snapshot );

        LogicalTable unPartitionedTable = partitionInfo.table;
        LogicalColumn partitionColumn = snapshot.rel().getColumn( partitionInfo.table.id, partitionInfo.columnName ).orElseThrow();

        // Update catalog table
        catalog.getAllocRel( partitionInfo.table.namespaceId ).addPartitionProperty(
                partitionInfo.table.id,
                result.right );

        // Get primary key of table and use PK to find all DataPlacements of table
        long pkid = partitionInfo.table.primaryKey;
        LogicalRelSnapshot relSnapshot = catalog.getSnapshot().rel();
        List<Long> pkColumnIds = relSnapshot.getPrimaryKey( pkid ).orElseThrow().fieldIds;

        // This gets us only one ccp per storeId (first part of PK)
        boolean fillStores;
        if ( stores == null ) {
            stores = new ArrayList<>();
            fillStores = true;
        } else {
            fillStores = false;
        }

        // Now get the partitioned table, partitionInfo still contains the basic/unpartitioned table.
        DataMigrator dataMigrator = statement.getTransaction().getDataMigrator();

        List<AllocationPlacement> placements = snapshot.alloc().getPlacementsFromLogical( unPartitionedTable.id );
        Map<AllocationPlacement, List<AllocationTable>> newAllocations = new HashMap<>();

        // add all allocations which we could use to "find" our data, as we create new partitions we exclude allocations with non-old partitions
        List<AllocationEntity> sourceAllocs = new ArrayList<>( catalog.getSnapshot().alloc().getFromLogical( unPartitionedTable.id ).stream().filter( a -> initialProperty.partitionIds.contains( a.partitionId ) ).toList() );

        List<DataStore<?>> finalStores = stores;
        statement.getTransaction().attachCommitAction( () -> {
            for ( AllocationPlacement placement : placements ) {
                if ( !fillStores ) {
                    continue;
                }
                // Ask router on which storeId(s) the table should be placed
                Adapter<?> adapter = AdapterManager.getInstance().getAdapter( placement.adapterId ).orElseThrow();
                if ( !(adapter instanceof DataStore<?> store) ) {
                    continue;
                }
                finalStores.add( store );

                List<AllocationTable> partitionAllocations = new ArrayList<>();

                for ( AllocationPartition partition : result.left ) {
                    partitionAllocations.add( addAllocationTable( partitionInfo.table.namespaceId, statement, unPartitionedTable, placement.id, partition.id, store, false ) );
                }

                newAllocations.put( placement, partitionAllocations );

                // Copy data from the old partition to new partitions
                catalog.updateSnapshot();

                dataMigrator.copyAllocationData(
                        statement.getTransaction(),
                        catalog.getSnapshot().getAdapter( store.getAdapterId() ).orElseThrow(),
                        sourceAllocs.stream().map( s -> s.unwrapOrThrow( AllocationTable.class ) ).toList(),
                        result.right,
                        newAllocations.get( placement ),
                        unPartitionedTable );


            }
        } );

        // Adjust indexes
        List<LogicalIndex> indexes = relSnapshot.getIndexes( unPartitionedTable.id, false );
        for ( LogicalIndex index : indexes ) {
            // Remove old index
            DataStore<?> ds = AdapterManager.getInstance().getStore( index.location ).orElseThrow();
            statement.getTransaction().attachCommitAction( () -> ds.dropIndex( statement.getPrepareContext(), index, result.right.partitionIds ) );
            catalog.getLogicalRel( partitionInfo.table.namespaceId ).deleteIndex( index.id );
            // Add new index
            LogicalIndex newIndex = catalog.getLogicalRel( partitionInfo.table.namespaceId ).addIndex(
                    unPartitionedTable.id,
                    index.key.fieldIds,
                    index.unique,
                    index.method,
                    index.methodDisplayName,
                    index.location,
                    index.type,
                    index.name,
                    null );
            if ( index.location < 0 ) {
                IndexManager.getInstance().addIndex( newIndex, statement );
            } else {
                statement.getTransaction().attachCommitAction( () -> {
                    String physicalName = ds.addIndex(
                            statement.getPrepareContext(),
                            index, newAllocations.entrySet().stream().filter( e -> e.getKey().adapterId == ds.adapterId ).findFirst().orElseThrow().getValue() );//catalog.getSnapshot().alloc().getPartitionsOnDataPlacement( ds.getAdapterId(), unPartitionedTable.id ) );
                    catalog.getLogicalRel( partitionInfo.table.namespaceId ).setIndexPhysicalName( index.id, physicalName );
                } );
            }
        }

        statement.getTransaction().attachCommitAction( () -> {
            // Remove old tables
            sourceAllocs.forEach( s -> deleteAllocation( statement, s ) );

            catalog.getAllocRel( partitionInfo.table.namespaceId ).deletePartitionGroup( snapshot.alloc().getPartitionProperty( unPartitionedTable.id ).orElseThrow().partitionIds.get( 0 ) );
            initialProperty.partitionIds.forEach( id -> catalog.getAllocRel( partitionInfo.table.namespaceId ).deletePartition( id ) );

            catalog.updateSnapshot();
            // Reset plan cache implementation cache & routing cache
            statement.getQueryProcessor().resetCaches();
        } );

    }


    private Pair<List<AllocationPartition>, PartitionProperty> addGroupsAndPartitions( PartitionInformation partitionInfo, Snapshot snapshot ) {
        LogicalColumn logicalColumn = snapshot.rel().getColumn( partitionInfo.table.id, partitionInfo.columnName ).orElseThrow();

        PartitionType actualPartitionType = PartitionType.getByName( partitionInfo.typeName );

        // Convert partition names and check whether they are unique
        List<String> sanitizedPartitionGroupNames = partitionInfo.partitionGroupNames
                .stream()
                .map( name -> name.trim().toLowerCase() )
                .toList();
        if ( sanitizedPartitionGroupNames.size() != new HashSet<>( sanitizedPartitionGroupNames ).size() ) {
            throw new GenericRuntimeException( "Name is not unique" );
        }

        // Check if specified partitionColumn is even part of the table
        if ( log.isDebugEnabled() ) {
            log.debug( "Creating partition group for table: {} with id {} on column: {}", partitionInfo.table.name, partitionInfo.table.id, logicalColumn.id );
        }

        // Get partition manager
        PartitionManagerFactory partitionManagerFactory = PartitionManagerFactory.getInstance();
        PartitionManager partitionManager = partitionManagerFactory.getPartitionManager( actualPartitionType );

        // Check whether partition function supports type of partition column
        if ( !partitionManager.supportsColumnOfType( logicalColumn.type ) ) {
            throw new GenericRuntimeException( "The partition function %s does not support columns of type %s", actualPartitionType, logicalColumn.type );
        }

        int numberOfPartitionGroups = partitionInfo.numberOfPartitionGroups;
        // Calculate how many partitions exist if partitioning is applied.
        if ( partitionInfo.partitionGroupNames.size() >= 2 && partitionInfo.numberOfPartitionGroups == 0 ) {
            numberOfPartitionGroups = partitionInfo.partitionGroupNames.size();
        }

        int numberOfPartitions = partitionInfo.numberOfPartitions;
        int numberOfPartitionsPerGroup = partitionManager.getNumberOfPartitionsPerGroup( numberOfPartitions );

        if ( partitionManager.requiresUnboundPartitionGroup() ) {
            // Because of the implicit unbound partition
            numberOfPartitionGroups = partitionInfo.partitionGroupNames.size();
            numberOfPartitionGroups += 1;
        }

        // Validate & adjust partition setup
        partitionInfo = partitionInfo.toBuilder().qualifiers( partitionManager.validateAdjustPartitionGroupSetup( partitionInfo.qualifiers, numberOfPartitionGroups, partitionInfo.partitionGroupNames, logicalColumn ) ).build();

        // Loop over value to create those partitions with partitionKey to uniquelyIdentify partition
        Map<AllocationPartitionGroup, List<AllocationPartition>> partitionGroups = new HashMap<>();
        for ( int i = 0; i < numberOfPartitionGroups; i++ ) {
            String partitionGroupName;
            AllocationPartitionGroup group;

            // Make last partition unbound partition
            if ( partitionManager.requiresUnboundPartitionGroup() && i == numberOfPartitionGroups - 1 ) {
                group = catalog.getAllocRel( partitionInfo.table.namespaceId ).addPartitionGroup(
                        partitionInfo.table.id,
                        "Unbound",
                        partitionInfo.table.namespaceId,
                        actualPartitionType,
                        numberOfPartitionsPerGroup,
                        true );
            } else {
                // If no names have been explicitly defined
                partitionGroupName = "part_" + i;
                if ( !partitionInfo.partitionGroupNames.isEmpty() ) {
                    partitionGroupName = partitionInfo.partitionGroupNames.get( i );
                }

                // Mainly needed for HASH
                group = catalog.getAllocRel( partitionInfo.table.namespaceId ).addPartitionGroup(
                        partitionInfo.table.id,
                        partitionGroupName,
                        partitionInfo.table.namespaceId,
                        actualPartitionType,
                        numberOfPartitionsPerGroup,
                        false );
            }
            List<AllocationPartition> partitions = new ArrayList<>();
            partitionGroups.put( group, partitions );
        }

        int j = 0;
        for ( AllocationPartitionGroup group : partitionGroups.keySet() ) {
            List<String> qualifiers = group.isUnbound ? null : (j < partitionInfo.qualifiers.size() ? partitionInfo.qualifiers.get( j++ ) : null);
            partitionGroups.put( group, List.of( catalog.getAllocRel( partitionInfo.table.namespaceId ).addPartition(
                    partitionInfo.table.id,
                    partitionInfo.table.namespaceId,
                    group.id,
                    group.name,
                    group.isUnbound,
                    PlacementType.AUTOMATIC,
                    DataPlacementRole.REFRESHABLE,
                    qualifiers,
                    PartitionType.NONE ) ) );
        }

        //get All PartitionGroups and then get all partitionIds  for each PG and add them to completeList of partitionIds
        List<AllocationPartition> partitions = partitionGroups.values().stream().flatMap( Collection::stream ).collect( Collectors.toList() );

        PartitionProperty partitionProperty;
        if ( actualPartitionType == PartitionType.TEMPERATURE ) {
            partitionProperty = handleTemperaturePartitioning( partitionInfo, numberOfPartitions, partitionGroups, partitions, logicalColumn, actualPartitionType );
        } else {
            partitionProperty = PartitionProperty.builder()
                    .entityId( logicalColumn.tableId )
                    .partitionType( actualPartitionType )
                    .isPartitioned( true )
                    .partitionColumnId( logicalColumn.id )
                    .partitionGroupIds( ImmutableList.copyOf( partitionGroups.keySet().stream().map( g -> g.id ).toList() ) )
                    .partitionIds( ImmutableList.copyOf( partitions.stream().map( p -> p.id ).toList() ) )
                    .reliesOnPeriodicChecks( false )
                    .build();
        }
        return Pair.of( partitions, partitionProperty );
    }


    private PartitionProperty handleTemperaturePartitioning( PartitionInformation partitionInfo, int numberOfPartitions, Map<AllocationPartitionGroup, List<AllocationPartition>> partitionGroups, List<AllocationPartition> partitions, LogicalColumn logicalColumn, PartitionType actualPartitionType ) {
        PartitionProperty partitionProperty;
        long frequencyInterval = ((RawTemperaturePartitionInformation) partitionInfo.rawPartitionInformation).getInterval();
        frequencyInterval = switch ( ((RawTemperaturePartitionInformation) partitionInfo.rawPartitionInformation).getIntervalUnit().toString() ) {
            case "days" -> frequencyInterval * 60 * 60 * 24;
            case "hours" -> frequencyInterval * 60 * 60;
            case "minutes" -> frequencyInterval * 60;
            default -> frequencyInterval;
        };

        int hotPercentageIn = Integer.parseInt( ((RawTemperaturePartitionInformation) partitionInfo.rawPartitionInformation).getHotAccessPercentageIn().toString() );
        int hotPercentageOut = Integer.parseInt( ((RawTemperaturePartitionInformation) partitionInfo.rawPartitionInformation).getHotAccessPercentageOut().toString() );

        //Initially distribute partitions as intended in a running system
        long numberOfPartitionsInHot = (long) numberOfPartitions * hotPercentageIn / 100;
        if ( numberOfPartitionsInHot == 0 ) {
            numberOfPartitionsInHot = 1;
        }

        long numberOfPartitionsInCold = numberOfPartitions - numberOfPartitionsInHot;

        // -1 because one partition is already created in HOT
        AllocationPartitionGroup firstGroup = partitionGroups.keySet().stream().findFirst().orElseThrow();

        // -1 because one partition is already created in HOT
        for ( int i = 0; i < numberOfPartitionsInHot - 1; i++ ) {
            partitions.add( catalog.getAllocRel( partitionInfo.table.namespaceId ).addPartition(
                    partitionInfo.table.id,
                    partitionInfo.table.namespaceId,
                    firstGroup.id,
                    null,
                    false,
                    PlacementType.AUTOMATIC,
                    DataPlacementRole.UP_TO_DATE,
                    null, PartitionType.NONE ) );
        }

        // -1 because one partition is already created in COLD
        AllocationPartitionGroup secondGroup = new ArrayList<>( partitionGroups.keySet() ).get( 1 );

        for ( int i = 0; i < numberOfPartitionsInCold - 1; i++ ) {
            partitions.add( catalog.getAllocRel( partitionInfo.table.namespaceId ).addPartition(
                    partitionInfo.table.id,
                    partitionInfo.table.namespaceId,
                    secondGroup.id,
                    null,
                    false,
                    PlacementType.AUTOMATIC,
                    DataPlacementRole.UP_TO_DATE,
                    null, PartitionType.NONE ) );
        }

        partitionProperty = TemperaturePartitionProperty.builder()
                .entityId( logicalColumn.tableId )
                .partitionType( actualPartitionType )
                .isPartitioned( true )
                .internalPartitionFunction( PartitionType.valueOf( ((RawTemperaturePartitionInformation) partitionInfo.rawPartitionInformation).getInternalPartitionFunction().toString().toUpperCase() ) )
                .partitionColumnId( logicalColumn.id )
                .partitionGroupIds( ImmutableList.copyOf( partitionGroups.keySet().stream().map( g -> g.id ).toList() ) )
                .partitionIds( ImmutableList.copyOf( partitions.stream().map( p -> p.id ).toList() ) )
                .partitionCostIndication( PartitionCostIndication.valueOf( ((RawTemperaturePartitionInformation) partitionInfo.rawPartitionInformation).getAccessPattern().toString().toUpperCase() ) )
                .frequencyInterval( frequencyInterval )
                .hotAccessPercentageIn( hotPercentageIn )
                .hotAccessPercentageOut( hotPercentageOut )
                .reliesOnPeriodicChecks( true )
                .hotPartitionGroupId( firstGroup.id )
                .coldPartitionGroupId( secondGroup.id )
                .numPartitions( partitions.size() )
                .numPartitionGroups( partitionGroups.size() )
                .build();
        return partitionProperty;
    }


    @Override
    public void dropTablePartition( LogicalTable table, Statement statement ) throws TransactionException {
        long tableId = table.id;
        Snapshot snapshot = statement.getTransaction().getSnapshot();

        if ( log.isDebugEnabled() ) {
            log.debug( "Merging partitions for table: {} with id {} on schema: {}",
                    table.name, table.id, snapshot.getNamespace( table.namespaceId ) );
        }

        LogicalRelSnapshot relSnapshot = catalog.getSnapshot().rel();

        PartitionProperty property = snapshot.alloc().getPartitionProperty( table.id ).orElseThrow();

        // Need to gather the partitionDistribution before actually merging
        // We need a columnPlacement for every partition

        // Update catalog table
        catalog.getAllocRel( table.namespaceId ).deleteProperty( tableId );

        // Get primary key of table and use PK to find all DataPlacements of table
        long pkid = table.primaryKey;
        List<Long> pkColumnIds = relSnapshot.getPrimaryKey( pkid ).orElseThrow().fieldIds;
        // Basically get first part of PK even if its compound of PK it is sufficient
        // This gets us only one ccp per storeId (first part of PK)

        DataMigrator dataMigrator = statement.getTransaction().getDataMigrator();
        List<LogicalColumn> logicalColumns = snapshot.rel().getColumns( tableId );

        Pair<AllocationPartition, PartitionProperty> partitionProperty = createSinglePartition( table.namespaceId, table );
        Set<AllocationEntity> sources = new HashSet<>();
        // For merge create only full placements on the used stores. Otherwise, partition constraints might not hold
        for ( AllocationPlacement placement : catalog.getSnapshot().alloc().getPlacementsFromLogical( tableId ) ) {

            Adapter<?> adapter = AdapterManager.getInstance().getAdapter( placement.adapterId ).orElseThrow();
            if ( !(adapter instanceof DataStore<?> store) ) {
                continue;
            }

            List<AllocationTable> sourceTables = new ArrayList<>( snapshot.alloc().getAllocsOfPlacement( placement.id ).stream().map( t -> t.unwrapOrThrow( AllocationTable.class ) ).toList() );
            List<Long> missingPartitions = new ArrayList<>( property.partitionIds );
            missingPartitions.removeAll( sourceTables.stream().map( s -> s.partitionId ).toList() );

            sources.addAll( sourceTables );

            for ( long missingPartition : missingPartitions ) {
                sourceTables.addAll( snapshot.alloc().getAllocsOfPartitions( missingPartition ).stream().filter( a -> a.adapterId != store.adapterId ).map( a -> a.unwrapOrThrow( AllocationTable.class ) ).toList() );
            }

            List<AllocationColumn> columns = snapshot.alloc().getColumns( placement.id );

            // First create new tables
            AllocationTable targetTable = addAllocationTable( table.namespaceId, statement, table, placement.id, partitionProperty.left.id, store, true );

            catalog.updateSnapshot();
            statement.getTransaction().attachCommitAction( () -> {
                dataMigrator.copyAllocationData(
                        statement.getTransaction(),
                        catalog.getSnapshot().getAdapter( store.getAdapterId() ).orElseThrow(),
                        sourceTables,
                        partitionProperty.right,
                        List.of( targetTable ),
                        table );
            } );

        }

        // Adjust indexes
        List<LogicalIndex> indexes = relSnapshot.getIndexes( table.id, false );
        for ( LogicalIndex index : indexes ) {
            // Remove old index
            DataStore<?> ds = AdapterManager.getInstance().getStore( index.location ).orElseThrow();
            statement.getTransaction().attachCommitAction( () -> ds.dropIndex( statement.getPrepareContext(), index, property.partitionIds ) );
            catalog.getLogicalRel( table.namespaceId ).deleteIndex( index.id );
            // Add new index
            LogicalIndex newIndex = catalog.getLogicalRel( table.namespaceId ).addIndex(
                    table.id,
                    index.key.fieldIds,
                    index.unique,
                    index.method,
                    index.methodDisplayName,
                    index.location,
                    index.type,
                    index.name,
                    null );
            if ( index.location < 0 ) {
                IndexManager.getInstance().addIndex( newIndex, statement );
            } else {
                statement.getTransaction().attachCommitAction( () -> {
                    AllocationPlacement placement = catalog.getSnapshot().alloc().getPlacement( ds.adapterId, tableId ).orElseThrow();
                    ds.addIndex(
                            statement.getPrepareContext(),
                            newIndex,
                            catalog.getSnapshot().alloc().getAllocsOfPlacement( placement.id ).stream().map( e -> e.unwrapOrThrow( AllocationTable.class ) ).toList() );//catalog.getSnapshot().alloc().getPartitionsOnDataPlacement( ds.getAdapterId(), mergedTable.id ) );
                } );
            }
        }

        statement.getTransaction().attachCommitAction( () -> {
            // Needs to be separated from loop above. Otherwise, we loose data
            sources.forEach( s -> deleteAllocation( statement, s ) );
            property.partitionIds.forEach( id -> catalog.getAllocRel( table.namespaceId ).deletePartition( id ) );
            // Loop over **old.partitionIds** to delete all partitions which are part of table
            // Needs to be done separately because partitionPlacements will be recursively dropped in `deletePartitionGroup` but are needed in dropTable
            for ( long partitionGroupId : property.partitionGroupIds ) {
                catalog.getAllocRel( table.namespaceId ).deletePartitionGroup( partitionGroupId );
            }

            catalog.updateSnapshot();
            // Reset query plan cache, implementation cache & routing cache
            statement.getQueryProcessor().resetCaches();
        } );

    }


    private LogicalColumn addColumn( long namespaceId, String columnName, ColumnTypeInformation typeInformation, Collation collation, PolyValue defaultValue, long tableId, int position ) {
        columnName = adjustNameIfNeeded( columnName, namespaceId );
        // check arrays to be correctly typed
        checkValidType( typeInformation );

        LogicalColumn addedColumn = catalog.getLogicalRel( namespaceId ).addColumn(
                columnName,
                tableId,
                position,
                typeInformation.type(),
                typeInformation.collectionType(),
                typeInformation.precision(),
                typeInformation.scale(),
                typeInformation.dimension(),
                typeInformation.cardinality(),
                typeInformation.nullable(),
                typeInformation.elementsNullable() == null || typeInformation.elementsNullable(),
                collation
        );

        // Add default value
        addedColumn = addDefaultValue( namespaceId, defaultValue, addedColumn );

        return addedColumn;
    }


    @Override
    public void createConstraint( ConstraintInformation information, long namespaceId, List<Long> columnIds, long tableId, Statement statement ) {
        String constraintName = information.name;
        if ( constraintName == null ) {
            constraintName = NameGenerator.generateConstraintName();
        }
        switch ( information.getType() ) {
            case UNIQUE:
                catalog.getLogicalRel( namespaceId ).addUniqueConstraint( tableId, constraintName, columnIds, statement );
                break;
            case PRIMARY:
                catalog.getLogicalRel( namespaceId ).addPrimaryKey( tableId, columnIds, statement );
                catalog.getLogicalRel( namespaceId ).addConstraint( tableId, ConstraintType.PRIMARY.name(), columnIds, ConstraintType.PRIMARY, statement );
                break;
            case FOREIGN:
                String foreignKeyTable = information.foreignKeyTable;
                long foreignTableId;
                assert foreignKeyTable != null;
                if ( foreignKeyTable.split( "\\." ).length == 1 ) {
                    foreignTableId = catalog.getSnapshot().rel().getTable( namespaceId, foreignKeyTable ).orElseThrow().id;
                } else if ( foreignKeyTable.split( "\\." ).length == 2 ) {
                    foreignTableId = catalog.getSnapshot().rel().getTable( foreignKeyTable.split( "\\." )[0], foreignKeyTable.split( "\\." )[1] ).orElseThrow().id;
                } else {
                    throw new GenericRuntimeException( "Invalid foreign key table name" );
                }
                long columnId = catalog.getSnapshot().rel().getColumn( foreignTableId, information.foreignKeyColumnName ).orElseThrow().id;
                long foreignKeyId = catalog.getLogicalRel( namespaceId ).addForeignKey( tableId, columnIds, foreignTableId, List.of( columnId ), constraintName, ForeignKeyOption.NONE, ForeignKeyOption.NONE );
                catalog.getLogicalRel( namespaceId ).addConstraint( tableId, ConstraintType.FOREIGN.name(), foreignKeyId, ConstraintType.FOREIGN, statement );

                break;
        }
    }


    @Override
    public void dropNamespace( String namespaceName, boolean ifExists, Statement statement ) {
        // Check if there is a schema with this name
        Optional<LogicalNamespace> optionalNamespace = catalog.getSnapshot().getNamespace( namespaceName );
        if ( optionalNamespace.isEmpty() ) {
            if ( ifExists ) {
                return;
            }

            throw new GenericRuntimeException( "The namespace does not exist" );
        }

        LogicalNamespace logicalNamespace = optionalNamespace.get();
        // Move an existing rejection earlier to prevent partial changes
        // and give a clear error.
        List<LogicalTable> tables = catalog.getSnapshot().rel().getTables( Pattern.of( namespaceName ), null );
        for ( LogicalTable table : tables ) {
            if ( table.entityType == EntityType.SOURCE ) {
                throw MappingError.Conflict.dropNamespaceBlocked( logicalNamespace.name, table.name );
            }
        }

        // Drop all collections in this namespace
        List<LogicalCollection> collections = catalog.getSnapshot().doc().getCollections( logicalNamespace.id, null );
        for ( LogicalCollection collection : collections ) {
            dropCollection( collection, statement );
        }

        // Drop all tables in this schema
        for ( LogicalTable table : tables ) {
            dropTable( table, statement );
        }

        if ( catalog.getSnapshot().graph().getGraph( logicalNamespace.id ).isPresent() ) {
            dropGraph( logicalNamespace.id, ifExists, statement );
        }

        // Drop schema
        catalog.dropNamespace( logicalNamespace.id );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();

    }


    @Override
    public void dropView( LogicalTable view, Statement statement ) {
        Snapshot snapshot = statement.getTransaction().getSnapshot();
        // Make sure that this is a table of type VIEW
        if ( view.entityType != EntityType.VIEW ) {
            throw new GenericRuntimeException( "Can only drop views with this method" );
        }

        // Check if views are dependent from this view
        checkViewDependencies( view );

        catalog.getLogicalRel( view.namespaceId ).flagTableForDeletion( view.id, true );
        // catalog.getLogicalRel( catalogView.namespaceId ).deleteViewDependencies( (LogicalView) catalogView );

        // Delete columns

        for ( LogicalColumn column : snapshot.rel().getColumns( view.id ) ) {
            catalog.getLogicalRel( view.namespaceId ).deleteColumn( column.id );
        }

        // Delete the view
        catalog.getLogicalRel( view.namespaceId ).deleteTable( view.id );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void dropMaterializedView( LogicalTable materializedView, Statement statement ) {
        // Make sure that this is a table of type Materialized View
        if ( materializedView.entityType != EntityType.MATERIALIZED_VIEW ) {
            throw new GenericRuntimeException( "Only materialized views can be dropped with this method" );
        }
        // Check if views are dependent from this view
        checkViewDependencies( materializedView );

        catalog.getLogicalRel( materializedView.namespaceId ).flagTableForDeletion( materializedView.id, true );
        // catalog.getLogicalRel( materializedView.namespaceId ).deleteViewDependencies( (LogicalView) materializedView );

        dropTable( materializedView, statement );

        // Reset query plan cache, implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    @Override
    public void dropTable( LogicalTable table, Statement statement ) {
        // todo Make sure that all adapters are of type storeId (and not source)
        catalog.removeSchemaMappingsForEntity( table.id );
        // Removing a source mapping exposes its retained columns and keys for complete cleanup.
        Snapshot snapshot = catalog.getSnapshot();

        // delete all allocations and physicals
        for ( AllocationEntity allocation : snapshot.alloc().getFromLogical( table.id ) ) {
            deleteAllocation( statement, allocation );
        }

        deleteTableCatalogEntries( table, statement, snapshot );

        // Monitor dropTables for statistics
        prepareMonitoring( statement, Kind.DROP_TABLE, table );

        // ON_COMMIT constraint needs no longer to be enforced if entity does no longer exist
        statement.getTransaction().removeUsedTable( table );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();

        catalog.updateSnapshot();
    }


    private void dropRemovedSourceTable( LogicalTable table, Statement statement ) {
        // remove Mapping when external source disappears
        // cleanup identifies the mapping by the logical table that is its target
        // TODO: when multiple mappings can share one physical source,
        //  the cleanup must distinguish source deletion from target deletion
        catalog.removeSchemaMappingsForEntity( table.id );
        Snapshot snapshot = catalog.getSnapshot();

        // delete all allocations and physicals
        for ( AllocationEntity allocation : snapshot.alloc().getFromLogical( table.id ) ) {
            deleteSourceAllocation( allocation );
        }

        deleteTableCatalogEntries( table, statement, snapshot );

        // ON_COMMIT constraint needs no longer to be enforced if entity does no longer exist
        statement.getTransaction().removeUsedTable( table );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();

        catalog.updateSnapshot();
    }


    private void dropRemovedSourceCollection( LogicalCollection collection, Statement statement ) {
        Snapshot snapshot = catalog.getSnapshot();

        Set<Long> placementIds = new HashSet<>();
        for ( AllocationEntity allocation : snapshot.alloc().getFromLogical( collection.id ) ) {
            catalog.getAdapterCatalog( allocation.adapterId ).ifPresent( adapterCatalog -> adapterCatalog.removeAllocAndPhysical( allocation.id ) );
            catalog.getAllocDoc( allocation.namespaceId ).removeAllocation( allocation.id );
            placementIds.add( allocation.placementId );
        }

        for ( long placementId : placementIds ) {
            catalog.getAllocDoc( collection.namespaceId ).removePlacement( placementId );
        }

        for ( AllocationPartition partition : snapshot.alloc().getPartitionsFromLogical( collection.id ) ) {
            catalog.getAllocDoc( collection.namespaceId ).removePartition( partition.id );
        }

        catalog.getLogicalDoc( collection.namespaceId ).deleteCollection( collection.id );

        statement.getQueryProcessor().resetCaches();
        catalog.updateSnapshot();
    }


    private void deleteTableCatalogEntries( LogicalTable table, Statement statement, Snapshot snapshot ) {
        // delete all partitions
        for ( AllocationPartition partition : snapshot.alloc().getPartitionsFromLogical( table.id ) ) {
            catalog.getAllocRel( table.namespaceId ).deletePartition( partition.id );
        }

        // delete all partition groups
        for ( AllocationPartitionGroup group : snapshot.alloc().getPartitionGroupsFromLogical( table.id ) ) {
            catalog.getAllocRel( table.namespaceId ).deletePartitionGroup( group.id );
        }

        // delete all placements
        for ( AllocationPlacement placement : snapshot.alloc().getPlacementsFromLogical( table.id ) ) {
            for ( AllocationColumn column : snapshot.alloc().getColumns( placement.id ) ) {
                catalog.getAllocRel( table.namespaceId ).deleteColumn( placement.id, column.columnId );
            }
            catalog.getAllocRel( table.namespaceId ).deletePlacement( placement.id );
        }

        catalog.getAllocRel( table.namespaceId ).deleteProperty( table.id );

        LogicalRelationalCatalog logicalCatalog = catalog.getLogicalRel( table.namespaceId );
        for ( LogicalForeignKey foreignKey : snapshot.rel().getExportedKeys( table.id ) ) {
            deleteForeignKeyForRefresh( table, foreignKey, snapshot.rel(), logicalCatalog );
        }

        // delete constraints
        for ( LogicalConstraint constraint : snapshot.rel().getConstraints( table.id ) ) {
            if ( table.entityType == EntityType.SOURCE || table.synchronizedSourceEntityId != null ) {
                catalog.getLogicalRel( table.namespaceId ).deleteConstraint( constraint.id );
            } else {
                dropConstraint( statement.getTransaction(), table, constraint.id );
            }
        }

        // delete keys
        for ( LogicalKey key : snapshot.rel().getTableKeys( table.id ) ) {
            catalog.getLogicalRel( table.namespaceId ).deleteKey( key.id );
        }

        // delete indexes
        for ( LogicalIndex index : snapshot.rel().getIndexes( table.id, false ) ) {
            catalog.getLogicalRel( table.namespaceId ).deleteIndex( index.id );
        }

        // delete logical columns
        for ( LogicalColumn column : snapshot.rel().getColumns( table.id ) ) {
            catalog.getLogicalRel( table.namespaceId ).deleteColumn( column.id );
        }

        catalog.getLogicalRel( table.namespaceId ).deleteTable( table.id );
    }


    private void deleteAllocation( Statement statement, AllocationEntity allocation ) {
        AdapterManager manager = AdapterManager.getInstance();
        statement.getTransaction().attachCommitAction( () -> manager.getStore( allocation.adapterId ).orElseThrow().dropTable( statement.getPrepareContext(), allocation.id ) );

        catalog.getAllocRel( allocation.namespaceId ).deleteAllocation( allocation.id );

        // Reset plan cache implementation cache & routing cache
        statement.getQueryProcessor().resetCaches();
    }


    private void deleteSourceAllocation( AllocationEntity allocation ) {
        catalog.getAdapterCatalog( allocation.adapterId ).ifPresent( adapterCatalog -> adapterCatalog.removeAllocAndPhysical( allocation.id ) );
        catalog.getAllocRel( allocation.namespaceId ).deleteAllocation( allocation.id );
    }


    @Override
    public void truncate( LogicalTable table, Statement statement ) {
        // Make sure that the table can be modified
        if ( !table.modifiable ) {
            throw new GenericRuntimeException( "Unable to modify a read-only table." );
        }

        // Monitor truncate for rowCount
        prepareMonitoring( statement, Kind.TRUNCATE, table );

        //  Execute truncate on all placements
        List<AllocationEntity> allocations = statement.getTransaction().getSnapshot().alloc().getFromLogical( table.id );
        allocations.forEach( a -> AdapterManager.getInstance().getAdapter( a.adapterId ).orElseThrow().truncate( statement.getPrepareContext(), a.id ) );
    }


    private void prepareMonitoring( Statement statement, Kind kind, LogicalTable catalogTable ) {
        prepareMonitoring( statement, kind, catalogTable, null );
    }


    private void prepareMonitoring( Statement statement, Kind kind, LogicalTable catalogTable, LogicalColumn logicalColumn ) {
        // Initialize Monitoring
        if ( statement.getMonitoringEvent() != null ) {
            return;
        }
        StatementEvent event = new DdlEvent();
        event.setMonitoringType( MonitoringType.from( kind ) );
        event.setTableId( catalogTable.id );
        event.setNamespaceId( catalogTable.namespaceId );
        if ( kind == Kind.DROP_COLUMN ) {
            event.setColumnId( logicalColumn.id );
        }
        statement.setMonitoringEvent( event );

    }


    @Override
    public void dropFunction() {
        throw new GenericRuntimeException( "Not supported yet" );
    }


    @Override
    public void setOption() {
        throw new GenericRuntimeException( "Not supported yet" );
    }


    @Override
    public void createType() {
        throw new GenericRuntimeException( "Not supported yet" );
    }


    @Override
    public void dropType() {
        throw new GenericRuntimeException( "Not supported yet" );
    }


    private record MappedSourceRefresh( String description, Consumer<Statement> apply ) {
    }


    private record SourceTableDiscovery(
            DataSource<?> sourceAdapter,
            Map<String, LogicalTable> knownTablesByIdentifier,
            Map<String, Map.Entry<String, List<ExportedColumn>>> exportedTablesByIdentifier ) {

    }


    private record SourceCollectionDiscovery(
            DataSource<?> sourceAdapter,
            Map<String, LogicalCollection> knownCollectionsByIdentifier,
            Map<String, ExportedDocument> exportedCollectionsByIdentifier ) {

    }


    @Value
    @Builder
    @Accessors(fluent = true)
    private static class SynchronizedSourceMaterializationRefreshPlan {

        LogicalTable connectedTable;
        AllocationEntity connectedAllocation;
        List<LogicalColumn> connectedColumns;
        List<ExportedColumn> missingColumns;
        List<LogicalColumn> droppedColumns;
        List<LogicalColumn> changedTypeColumns;
        Map<String, ExportedColumn> sourceColumnsByPhysicalName;
        List<ExportedColumn> orderedSourceColumns;
        List<ForeignKeySignature> sourceForeignKeySignatures;
        boolean hasReorderedColumns;
        String primaryKeyChangeDescription;
        List<String> applicableForeignKeyChangeDescriptions;
        List<String> changeDescriptions;
        boolean sourceEntityDeleted;


        static SynchronizedSourceMaterializationRefreshPlan empty( LogicalTable connectedTable ) {
            return SynchronizedSourceMaterializationRefreshPlan.builder()
                    .connectedTable( connectedTable )
                    .connectedAllocation( null )
                    .connectedColumns( List.of() )
                    .missingColumns( List.of() )
                    .droppedColumns( List.of() )
                    .changedTypeColumns( List.of() )
                    .sourceColumnsByPhysicalName( Map.of() )
                    .orderedSourceColumns( List.of() )
                    .sourceForeignKeySignatures( List.of() )
                    .hasReorderedColumns( false )
                    .primaryKeyChangeDescription( null )
                    .applicableForeignKeyChangeDescriptions( List.of() )
                    .changeDescriptions( List.of() )
                    .sourceEntityDeleted( false )
                    .build();
        }


        static SynchronizedSourceMaterializationRefreshPlan sourceDeleted( LogicalTable connectedTable, String message ) {
            return SynchronizedSourceMaterializationRefreshPlan.builder()
                    .connectedTable( connectedTable )
                    .connectedAllocation( null )
                    .connectedColumns( List.of() )
                    .missingColumns( List.of() )
                    .droppedColumns( List.of() )
                    .changedTypeColumns( List.of() )
                    .sourceColumnsByPhysicalName( Map.of() )
                    .orderedSourceColumns( List.of() )
                    .sourceForeignKeySignatures( List.of() )
                    .hasReorderedColumns( false )
                    .primaryKeyChangeDescription( null )
                    .applicableForeignKeyChangeDescriptions( List.of() )
                    .changeDescriptions( List.of( message ) )
                    .sourceEntityDeleted( true )
                    .build();
        }

    }


    @Value
    @Builder
    @Accessors(fluent = true)
    private static class SourceSchemaRefreshPlan {

        LogicalTable logicalTable;
        AllocationEntity sourceAllocation;
        String sourceSchemaName;
        String sourceTableName;
        AdapterCatalog sourceAdapterCatalog;
        long sourceAdapterId;
        List<LogicalColumn> currentLogicalColumns;
        List<ExportedColumn> orderedSourceColumns;
        List<ExportedForeignKey> sourceForeignKeys;
        Map<String, ExportedColumn> sourceColumnsByPhysicalName;
        List<ExportedColumn> missingColumns;
        List<LogicalColumn> droppedColumns;
        List<PhysicalColumn> changedTypeColumns;
        boolean hasReorderedColumns;
        boolean hasChangedForeignKeys;
        List<String> changeDescriptions;
        boolean unsupported;
        boolean sourceEntityDeleted;


        static SourceSchemaRefreshPlan empty( LogicalTable table, String sourceSchemaName, String sourceTableName ) {
            return SourceSchemaRefreshPlan.builder()
                    .logicalTable( table )
                    .sourceAllocation( null )
                    .sourceSchemaName( sourceSchemaName )
                    .sourceTableName( sourceTableName )
                    .sourceAdapterCatalog( null )
                    .sourceAdapterId( -1 )
                    .currentLogicalColumns( List.of() )
                    .orderedSourceColumns( List.of() )
                    .sourceForeignKeys( List.of() )
                    .sourceColumnsByPhysicalName( Map.of() )
                    .missingColumns( List.of() )
                    .droppedColumns( List.of() )
                    .changedTypeColumns( List.of() )
                    .hasReorderedColumns( false )
                    .hasChangedForeignKeys( false )
                    .changeDescriptions( List.of() )
                    .unsupported( false )
                    .sourceEntityDeleted( false )
                    .build();
        }


        static SourceSchemaRefreshPlan deleted( LogicalTable table, String sourceSchemaName, String sourceTableName ) {
            return SourceSchemaRefreshPlan.builder()
                    .logicalTable( table )
                    .sourceAllocation( null )
                    .sourceSchemaName( sourceSchemaName )
                    .sourceTableName( sourceTableName )
                    .sourceAdapterCatalog( null )
                    .sourceAdapterId( -1 )
                    .currentLogicalColumns( List.of() )
                    .orderedSourceColumns( List.of() )
                    .sourceForeignKeys( List.of() )
                    .sourceColumnsByPhysicalName( Map.of() )
                    .missingColumns( List.of() )
                    .droppedColumns( List.of() )
                    .changedTypeColumns( List.of() )
                    .hasReorderedColumns( false )
                    .hasChangedForeignKeys( false )
                    .changeDescriptions( List.of() )
                    .unsupported( false )
                    .sourceEntityDeleted( true )
                    .build();
        }


        static SourceSchemaRefreshPlan unsupported( LogicalTable table ) {
            return SourceSchemaRefreshPlan.builder()
                    .logicalTable( table )
                    .sourceAllocation( null )
                    .sourceSchemaName( null )
                    .sourceTableName( null )
                    .sourceAdapterCatalog( null )
                    .sourceAdapterId( -1 )
                    .currentLogicalColumns( List.of() )
                    .orderedSourceColumns( List.of() )
                    .sourceForeignKeys( List.of() )
                    .sourceColumnsByPhysicalName( Map.of() )
                    .missingColumns( List.of() )
                    .droppedColumns( List.of() )
                    .changedTypeColumns( List.of() )
                    .hasReorderedColumns( false )
                    .hasChangedForeignKeys( false )
                    .changeDescriptions( List.of() )
                    .unsupported( true )
                    .sourceEntityDeleted( false )
                    .build();
        }


        boolean hasChanges() {
            return !missingColumns.isEmpty()
                    || !droppedColumns.isEmpty()
                    || !changedTypeColumns.isEmpty()
                    || hasReorderedColumns
                    || hasChangedForeignKeys;
        }

    }


    private record AddedSourceColumn( LogicalColumn logicalColumn, AllocationColumn allocationColumn ) {

    }


    private record ForeignKeySignature(
            String name,
            List<Long> columnIds,
            long referencedTableId,
            List<Long> referencedColumnIds,
            ForeignKeyOption updateRule,
            ForeignKeyOption deleteRule ) {

    }


    private record ForeignKeyIdentity(
            List<Long> columnIds,
            long referencedTableId,
            List<Long> referencedColumnIds,
            ForeignKeyOption updateRule,
            ForeignKeyOption deleteRule ) {

    }


    private record SynchronizedForeignKeyRefreshInfo(
            List<ForeignKeySignature> signatures,
            List<String> blockedDescriptions ) {

    }

}
