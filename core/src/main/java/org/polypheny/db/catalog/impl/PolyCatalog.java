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

package org.polypheny.db.catalog.impl;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.collect.ImmutableMap;
import io.activej.serializer.BinarySerializer;
import io.activej.serializer.annotations.Deserialize;
import io.activej.serializer.annotations.Serialize;
import java.beans.PropertyChangeListener;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.polypheny.db.adapter.Adapter;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.IdBuilder;
import org.polypheny.db.catalog.catalogs.AdapterCatalog;
import org.polypheny.db.catalog.catalogs.AllocationCatalog;
import org.polypheny.db.catalog.catalogs.AllocationDocumentCatalog;
import org.polypheny.db.catalog.catalogs.AllocationGraphCatalog;
import org.polypheny.db.catalog.catalogs.AllocationRelationalCatalog;
import org.polypheny.db.catalog.catalogs.LogicalCatalog;
import org.polypheny.db.catalog.catalogs.LogicalDocumentCatalog;
import org.polypheny.db.catalog.catalogs.LogicalGraphCatalog;
import org.polypheny.db.catalog.catalogs.LogicalRelationalCatalog;
import org.polypheny.db.catalog.entity.LogicalAdapter;
import org.polypheny.db.catalog.entity.LogicalAdapter.AdapterType;
import org.polypheny.db.catalog.entity.LogicalQueryInterface;
import org.polypheny.db.catalog.entity.LogicalUser;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalView;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.physical.PhysicalEntity;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.impl.allocation.PolyAllocDocCatalog;
import org.polypheny.db.catalog.impl.allocation.PolyAllocGraphCatalog;
import org.polypheny.db.catalog.impl.allocation.PolyAllocRelCatalog;
import org.polypheny.db.catalog.impl.logical.DocumentCatalog;
import org.polypheny.db.catalog.impl.logical.GraphCatalog;
import org.polypheny.db.catalog.impl.logical.RelationalCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.Pattern;
import org.polypheny.db.catalog.persistance.FilePersister;
import org.polypheny.db.catalog.persistance.InMemoryPersister;
import org.polypheny.db.catalog.persistance.Persister;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.catalog.snapshot.impl.SnapshotBuilder;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.nodes.Node;
import org.polypheny.db.processing.Processor;
import org.polypheny.db.processing.QueryContext.ParsedQueryContext;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.PolySerializable;
import org.polypheny.db.util.Pair;


/**
 * Central catalog, which distributes the operations to the corresponding model catalogs.
 */
@Slf4j
public class PolyCatalog extends Catalog implements PolySerializable {

    private final static JsonMapper MAPPER = JsonMapper.builder()
            .configure( MapperFeature.AUTO_DETECT_CREATORS, false )
            .configure( MapperFeature.AUTO_DETECT_FIELDS, false )
            .configure( MapperFeature.AUTO_DETECT_GETTERS, false )
            .configure( MapperFeature.AUTO_DETECT_IS_GETTERS, false )
            .configure( MapperFeature.AUTO_DETECT_SETTERS, false )
            .configure( SerializationFeature.FAIL_ON_EMPTY_BEANS, false )
            .build();
    @Serialize
    @JsonProperty
    public final Map<Long, LogicalCatalog> logicalCatalogs;
    @Serialize
    @JsonProperty
    public final Map<Long, AllocationCatalog> allocationCatalogs;
    @Serialize
    @JsonProperty
    @Getter
    public final Map<Long, LogicalUser> users;
    @Serialize
    @JsonProperty
    @Getter
    public final Map<Long, LogicalAdapter> adapters;
    @Serialize
    @JsonProperty
    @Getter
    public final Map<Long, LogicalQueryInterface> interfaces;
    @Getter
    public final Map<Long, AdapterCatalog> adapterCatalogs;
    @Serialize
    @JsonProperty
    public final Map<Long, AdapterRestore> adapterRestore;
    @Serialize
    @JsonProperty
    public final Map<Long, SchemaMapping> schemaMappings;

    @Serialize
    @JsonProperty
    public final IdBuilder idBuilder;
    @Getter
    private final BinarySerializer<PolyCatalog> serializer = PolySerializable.buildSerializer( PolyCatalog.class );
    private final Persister persister;

    // Runtime adapter objects cannot be reconstructed from their normalized persistence records.
    private Runnable runtimeRollback = () -> {
    };
    private Snapshot committedSnapshot;
    private boolean catalogUpdateActive;
    private boolean catalogUpdateCommitted;
    private Thread catalogUpdateThread;
    private Snapshot catalogUpdateSnapshot;

    private final AtomicBoolean dirty = new AtomicBoolean( false );
    @Getter
    PropertyChangeListener changeListener = evt -> dirty.set( true );
    private volatile Snapshot snapshot;
    private String backup;


    public PolyCatalog() {
        this(
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of(),
                Map.of(),
                IdBuilder.getInstance() );
    }


    public PolyCatalog(
            @Deserialize("users") Map<Long, LogicalUser> users,
            @Deserialize("logicalCatalogs") Map<Long, LogicalCatalog> logicalCatalogs,
            @Deserialize("allocationCatalogs") Map<Long, AllocationCatalog> allocationCatalogs,
            @Deserialize("adapterRestore") Map<Long, AdapterRestore> adapterRestore,
            @Deserialize("adapters") Map<Long, LogicalAdapter> adapters,
            @Deserialize("interfaces") Map<Long, LogicalQueryInterface> interfaces,
            @Deserialize("schemaMappings") Map<Long, SchemaMapping> schemaMappings,
            @Deserialize("idBuilder") IdBuilder idBuilder ) {
        // persistent data
        this.idBuilder = idBuilder;
        this.users = new ConcurrentHashMap<>( users );
        this.logicalCatalogs = new ConcurrentHashMap<>( logicalCatalogs );
        this.allocationCatalogs = new ConcurrentHashMap<>( allocationCatalogs );
        this.adapters = new ConcurrentHashMap<>( adapters );
        this.interfaces = new ConcurrentHashMap<>( interfaces );
        this.adapterRestore = new ConcurrentHashMap<>( adapterRestore );
        this.schemaMappings = new ConcurrentHashMap<>( schemaMappings );

        // temporary data
        this.adapterCatalogs = new ConcurrentHashMap<>();

        this.persister = memoryCatalog ? new InMemoryPersister() : new FilePersister();

    }


    @Override
    public void init() {
        updateSnapshot();
        backup = serialize();
        committedSnapshot = snapshot;
        runtimeRollback = createRuntimeRollback();

        Catalog.afterInit.forEach( Runnable::run );
    }


    @Override
    public Snapshot getSnapshot() {
        if ( Thread.currentThread() == catalogUpdateThread && catalogUpdateSnapshot != null ) {
            return catalogUpdateSnapshot;
        }
        return snapshot;
    }


    @Override
    public synchronized void updateSnapshot() {
        // separate building a snapshot from publishing it
        // Outside a grouped update: rebuild and publish the snapshot as before.
        // Inside a grouped update: rebuild a private working snapshot without publishing it or notifying observers.

        Snapshot updated = SnapshotBuilder.createSnapshot( idBuilder.getNewSnapshotId(), this, logicalCatalogs, allocationCatalogs, schemaMappings );
        if ( catalogUpdateActive ) {
            catalogUpdateSnapshot = updated;
            return;
        }
        this.snapshot = updated;

        this.listeners.firePropertyChange( "snapshot", null, this.snapshot );
    }


    @Override
    public void change() {
        // empty for now
        this.dirty.set( true );
        updateSnapshot();
    }

    //region Mapping functionality
    @Override
    public Map<Long, SchemaMapping> getSchemaMappings() {
        return Map.copyOf( schemaMappings );
    }


    @Override
    public synchronized void addSchemaMapping( SchemaMapping mapping ) {
        Objects.requireNonNull( mapping, "mapping" );
        if ( schemaMappings.containsKey( mapping.id() ) ) {
            throw MappingError.Duplicate.mappingId( mapping.id() );
        }
        validateMappingName( mapping );
        Map<Long, SchemaMapping> candidate = new ConcurrentHashMap<>( schemaMappings );
        candidate.put( mapping.id(), mapping );
        SnapshotBuilder.createSnapshot( snapshot == null ? 0 : snapshot.id(), this, logicalCatalogs, allocationCatalogs, candidate );
        schemaMappings.put( mapping.id(), mapping );
        change();
    }


    @Override
    public synchronized void removeSchemaMapping( long mappingId ) {
        SchemaMapping mapping = schemaMappings.get( mappingId );
        if ( mapping != null ) {
            String reason = SchemaMappingManager.removalBlockedReason( this, mapping );
            if ( reason != null ) {
                throw MappingError.Conflict.removalBlocked( mapping.name(), reason, List.of( mapping.name() ) );
            }
            schemaMappings.remove( mappingId );
            change();
        }
    }


    @Override
    public synchronized void removeSchemaMappingsForEntity( long logicalEntityId ) {
        SchemaMappingManager.validateSourceEntityRemoval( getSnapshot(), logicalEntityId );
        List<Long> mappingIds = SchemaMappingManager.getMappingIdsForEntities( schemaMappings.values(), Set.of( logicalEntityId ) );
        if ( schemaMappings.keySet().removeAll( mappingIds ) ) {
            change();
        }
    }


    @Override
    public synchronized void removeSchemaMappingsForAllocation( long allocationId ) {
        SchemaMappingManager.validateSourceAllocationRemoval( getSnapshot(), allocationId );
        if ( schemaMappings.values().removeIf( mapping -> Objects.equals( mapping.sourceAllocationId(), allocationId ) ) ) {
            change();
        }
    }

    @Override
    public synchronized void updateSchemaMapping( SchemaMapping mapping ) {
        SchemaMapping previous = schemaMappings.get( mapping.id() );
        if ( previous == null ) {
            throw MappingError.Missing.mapping( mapping.id() );
        }
        if ( previous.targetEntityId() != mapping.targetEntityId() ) {
            throw MappingError.Conflict.logicalOwnerChanged();
        }
        if ( SchemaMappingManager.isRelToDocumentMapping( previous ) && (!SchemaMappingManager.isRelToDocumentMapping( mapping )
                || !Objects.equals( previous.sourceAllocationId(), mapping.sourceAllocationId() )) ) {
            throw MappingError.Validation.fields( Map.of( "sourceAllocationId", "The physical source binding is fixed." ) );
        }
        validateMappingName( mapping );
        Map<Long, SchemaMapping> candidate = new ConcurrentHashMap<>( schemaMappings );
        candidate.put( mapping.id(), mapping );
        SnapshotBuilder.createSnapshot( snapshot.id(), this, logicalCatalogs, allocationCatalogs, candidate );
        schemaMappings.put( mapping.id(), mapping );
        change();
    }


    private void validateMappingName( SchemaMapping mapping ) {
        if ( SchemaMappingManager.isMappingNameTaken( schemaMappings.values(), mapping.name(), mapping.id() ) ) {
            throw MappingError.Duplicate.mappingName( mapping.name() );
        }
    }


    //endregion


    /**
     * Groups catalog mutations and the owning transaction's commit into one publication.
     * All failures before a successful commit use the ordinary catalog rollback checkpoint.
     */
    @Override
    public synchronized void runCatalogUpdate( Runnable updateAndCommit ) {
        if ( catalogUpdateActive || dirty.get() ) {
            throw new GenericRuntimeException( "Finish pending catalog changes before starting a catalog update." );
        }
        catalogUpdateActive = true;
        catalogUpdateCommitted = false;
        catalogUpdateThread = Thread.currentThread();
        catalogUpdateSnapshot = snapshot;
        try {
            updateAndCommit.run();
            if ( !catalogUpdateCommitted ) {
                throw new IllegalStateException( "A catalog update must commit its owning transaction." );
            }
        } catch ( RuntimeException | Error failure ) {
            if ( !catalogUpdateCommitted ) {
                try {
                    rollback();
                } catch ( RuntimeException | Error rollbackFailure ) {
                    failure.addSuppressed( rollbackFailure );
                }
            }
            throw failure;
        } finally {
            catalogUpdateSnapshot = null;
            catalogUpdateThread = null;
            catalogUpdateActive = false;
        }
    }


    private Runnable createRuntimeRollback() {
        Map<Long, AdapterCatalog> committedAdapters = Map.copyOf( adapterCatalogs );
        List<Runnable> restores = new ArrayList<>();
        committedAdapters.values().forEach( adapter -> restores.add( adapter.createRollbackAction() ) );
        // View plans and collations are runtime metadata omitted by the catalog serializer.
        logicalCatalogs.forEach( ( id, logical ) -> {
            if ( logical instanceof RelationalCatalog relational ) {
                var nodes = Map.copyOf( relational.nodes );
                var collations = Map.copyOf( relational.collations );
                var flaggedTables = Set.copyOf( relational.getTablesFlaggedForDeletion() );
                restores.add( () -> {
                    RelationalCatalog restored = (RelationalCatalog) logicalCatalogs.get( id );
                    restored.nodes.putAll( nodes );
                    restored.collations.putAll( collations );
                    restored.getTablesFlaggedForDeletion().addAll( flaggedTables );
                } );
            }
        } );
        return () -> {
            restores.forEach( Runnable::run );
            adapterCatalogs.clear();
            adapterCatalogs.putAll( committedAdapters );
        };
    }


    @Override
    public String getJson() {
        try {
            return MAPPER.writeValueAsString( this );
        } catch ( JsonProcessingException e ) {
            throw new GenericRuntimeException( e );
        }
    }


    public synchronized void commit() {
        if ( !this.dirty.get() ) {
            if ( catalogUpdateActive ) {
                catalogUpdateCommitted = true;
            }
            log.debug( "Nothing changed" );
            return;
        }

        log.debug( "commit" );

        this.adapterRestore.clear();
        adapterCatalogs.forEach( ( id, catalog ) -> {
            Map<Long, List<PhysicalEntity>> restore = catalog.allocToPhysicals.entrySet().stream().collect( Collectors.toMap( Entry::getKey, a -> a.getValue().stream().map( key -> catalog.physicals.get( key ).normalize() ).toList() ) );
            this.adapterRestore.put( id, new AdapterRestore( id, restore, catalog.allocations ) );
        } );

        Snapshot candidate = SnapshotBuilder.createSnapshot( idBuilder.getNewSnapshotId(), this, logicalCatalogs, allocationCatalogs, schemaMappings );
        String candidateImage = serialize();
        Runnable candidateRuntimeRollback = createRuntimeRollback();
        // Do not replace the last known-good backup or publish names until persistence succeeds.
        persister.write( candidateImage );
        this.backup = candidateImage;
        this.snapshot = candidate;
        this.catalogUpdateSnapshot = null;
        this.committedSnapshot = candidate;
        this.runtimeRollback = candidateRuntimeRollback;
        this.dirty.set( false );

        if ( catalogUpdateActive ) {
            catalogUpdateCommitted = true;
        }
        try {
            this.listeners.firePropertyChange( "snapshot", null, this.snapshot );
        } catch ( RuntimeException e ) {
            log.error( "Catalog committed, but a snapshot observer failed", e );
        }
    }


    public synchronized void rollback() {
        if ( catalogUpdateActive && catalogUpdateCommitted ) {
            return;
        }
        Snapshot previous = snapshot;
        restoreLastState();
        runtimeRollback.run();
        snapshot = committedSnapshot;
        catalogUpdateSnapshot = null;
        dirty.set( false );

        log.debug( "rollback" );
        if ( previous != snapshot ) {
            this.listeners.firePropertyChange( "snapshot", null, snapshot );
        }
    }


    private void restoreLastState() {
        PolyCatalog old = PolySerializable.deserialize( backup, PolyCatalog.class );

        users.clear();
        users.putAll( old.users );
        logicalCatalogs.clear();
        logicalCatalogs.putAll( old.logicalCatalogs );
        allocationCatalogs.clear();
        allocationCatalogs.putAll( old.allocationCatalogs );
        adapters.clear();
        adapters.putAll( old.adapters );
        interfaces.clear();
        interfaces.putAll( old.interfaces );
        adapterRestore.clear();
        adapterRestore.putAll( old.adapterRestore );
        schemaMappings.clear();
        schemaMappings.putAll( old.schemaMappings );
        idBuilder.restore( old.idBuilder );
    }


    private void validateNamespaceType( long id, DataModel type ) {
        if ( logicalCatalogs.get( id ).getLogicalNamespace().dataModel != type ) {
            throw new GenericRuntimeException( "Error while retrieving namespace type" );
        }
    }


    @Override
    public LogicalRelationalCatalog getLogicalRel( long namespaceId ) {
        validateNamespaceType( namespaceId, DataModel.RELATIONAL );
        return (LogicalRelationalCatalog) logicalCatalogs.get( namespaceId );
    }


    @Override
    public LogicalDocumentCatalog getLogicalDoc( long namespaceId ) {
        validateNamespaceType( namespaceId, DataModel.DOCUMENT );
        return (LogicalDocumentCatalog) logicalCatalogs.get( namespaceId );
    }


    @Override
    public LogicalGraphCatalog getLogicalGraph( long namespaceId ) {
        validateNamespaceType( namespaceId, DataModel.GRAPH );
        return (LogicalGraphCatalog) logicalCatalogs.get( namespaceId );
    }


    @Override
    public AllocationRelationalCatalog getAllocRel( long namespaceId ) {
        validateNamespaceType( namespaceId, DataModel.RELATIONAL );
        return (AllocationRelationalCatalog) allocationCatalogs.get( namespaceId );
    }


    @Override
    public AllocationDocumentCatalog getAllocDoc( long namespaceId ) {
        validateNamespaceType( namespaceId, DataModel.DOCUMENT );
        return (AllocationDocumentCatalog) allocationCatalogs.get( namespaceId );
    }


    @Override
    public AllocationGraphCatalog getAllocGraph( long namespaceId ) {
        validateNamespaceType( namespaceId, DataModel.GRAPH );
        return (AllocationGraphCatalog) allocationCatalogs.get( namespaceId );
    }


    @Override
    public Optional<AdapterCatalog> getAdapterCatalog( long id ) {
        return Optional.ofNullable( adapterCatalogs.get( id ) );
    }


    @Override
    public void addStoreSnapshot( AdapterCatalog snapshot ) {
        adapterCatalogs.put( snapshot.adapterId, snapshot );
    }


    @Override
    public long createUser( String name, String password ) {
        long id = idBuilder.getNewUserId();
        users.put( id, new LogicalUser( id, name, password ) );
        return id;
    }


    public long createNamespace( String name, DataModel dataModel, boolean caseSensitive, boolean hidden ) {
        // cannot separate namespace and entity ids, as there are models which have their entity on the namespace level
        long id = idBuilder.getNewLogicalId();
        LogicalNamespace namespace = new LogicalNamespace( id, name, dataModel, caseSensitive, hidden );

        Pair<LogicalCatalog, AllocationCatalog> catalogs = switch ( dataModel ) {
            case RELATIONAL -> Pair.of( new RelationalCatalog( namespace ), new PolyAllocRelCatalog( namespace ) );
            case DOCUMENT -> Pair.of( new DocumentCatalog( namespace ), new PolyAllocDocCatalog( namespace ) );
            case GRAPH -> Pair.of( new GraphCatalog( namespace ), new PolyAllocGraphCatalog( namespace ) );
        };

        logicalCatalogs.put( id, catalogs.left );
        allocationCatalogs.put( id, catalogs.right );

        change();
        return id;
    }


    @Override
    public void renameNamespace( long id, String name ) {
        if ( logicalCatalogs.get( id ) == null ) {
            return;
        }

        logicalCatalogs.put( id, logicalCatalogs.get( id ).withLogicalNamespace( logicalCatalogs.get( id ).getLogicalNamespace().withName( name ) ) );

        change();
    }


    @Override
    public synchronized void dropNamespace( long id ) {
        // relational
        if ( logicalCatalogs.get( id ) instanceof LogicalRelationalCatalog rel ) {
            rel.getTables().keySet().forEach( entityId -> SchemaMappingManager.validateSourceEntityRemoval( getSnapshot(), entityId ) );
            SchemaMappingManager.getMappingIdsForEntities( schemaMappings.values(), rel.getTables().keySet() ).forEach( schemaMappings.keySet()::remove );
        }
        // document
        if ( logicalCatalogs.get( id ) instanceof LogicalDocumentCatalog doc ) {
            SchemaMappingManager.getMappingIdsForEntities( schemaMappings.values(), doc.getCollections().keySet() ).forEach( schemaMappings.keySet()::remove );
        }
        logicalCatalogs.remove( id );
        allocationCatalogs.remove( id );

        change();
    }


    @Override
    public long createAdapter( String uniqueName, String clazz, AdapterType type, Map<String, String> settings, DeployMode mode ) {
        long id = idBuilder.getNewAdapterId();
        adapters.put( id, new LogicalAdapter( id, uniqueName, clazz, type, mode, settings ) );
        change();
        return id;
    }


    @Override
    public void updateAdapterSettings( long adapterId, Map<String, String> newSettings ) {
        if ( !adapters.containsKey( adapterId ) ) {
            return;
        }
        adapters.put( adapterId, adapters.get( adapterId ).toBuilder().settings( ImmutableMap.copyOf( newSettings ) ).build() );
        change();
    }


    @Override
    public void dropAdapter( long id ) {
        getSnapshot().alloc().getEntitiesOnAdapter( id ).orElse( List.of() )
                .forEach( allocation -> SchemaMappingManager.validateSourceAllocationRemoval( getSnapshot(), allocation.id ) );
        adapterCatalogs.remove( id );
        adapterRestore.remove( id );
        adapters.remove( id );
        change();
    }


    @Override
    public long createQueryInterface( String uniqueName, String interfaceName, Map<String, String> settings ) {
        long id = idBuilder.getNewInterfaceId();

        synchronized ( this ) {
            if ( interfaces.values().stream().anyMatch( l -> l.name.equals( uniqueName ) ) ) {
                throw new GenericRuntimeException( "There is already a query interface with name " + uniqueName );
            }
            interfaces.put( id, new LogicalQueryInterface( id, uniqueName, interfaceName, settings ) );
        }

        change();
        return id;
    }


    @Override
    public void dropQueryInterface( long id ) {
        interfaces.remove( id );
        change();
    }


    @Override
    public void restore( Transaction transaction ) {
        String persisted = persister.read();
        if ( persisted == null || persisted.isEmpty() ) {
            log.warn( "No file found to restore" );
            return;
        }
        this.backup = persisted;
        // set old state;
        restoreLastState();
        // only for templates
        this.snapshot = SnapshotBuilder.createSnapshot( idBuilder.getNewSnapshotId(), this, Map.of(), Map.of(), Map.of() );
        AdapterManager.getInstance().restoreAdapters( List.copyOf( adapters.values() ) );

        adapterRestore.forEach( ( id, restore ) -> {
            Adapter<?> adapter = AdapterManager.getInstance().getAdapter( id ).orElseThrow();
            restore.activate( adapter, transaction.createStatement().getPrepareContext() );
        } );

        updateSnapshot();

        restoreViews( transaction );

        updateSnapshot();
        committedSnapshot = snapshot;
        runtimeRollback = createRuntimeRollback();
        dirty.set( false );
    }


    private void restoreViews( Transaction transaction ) {
        Statement statement = transaction.createStatement();
        snapshot.rel().getTables( (Pattern) null, null ).forEach( table -> {
            if ( table instanceof LogicalView view ) {
                Processor sqlProcessor = statement.getTransaction().getProcessor( view.language );
                Node node = sqlProcessor.parse( view.query ).get( 0 );
                AlgRoot algRoot = sqlProcessor.translate( statement,
                        ParsedQueryContext.builder()
                                .query( view.query )
                                .language( view.language )
                                .queryNode( sqlProcessor.validate(
                                        statement.getTransaction(), node, RuntimeConfig.ADD_DEFAULT_VALUES_IN_INSERTS.getBoolean() ).left )
                                .origin( statement.getTransaction().getOrigin() )
                                .build() );
                getLogicalRel( view.namespaceId ).setNodeAndCollation( view.id, algRoot.alg, algRoot.collation );
            }
        } );
        transaction.commit();
    }


    @Override
    public void close() {
        log.error( "closing" );
    }


    @Override
    public void clear() {
        log.error( "clearing" );
    }


    @Override
    public PolySerializable copy() {
        return PolySerializable.deserialize( serialize(), PolyCatalog.class );
    }

}
