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

package org.polypheny.db.catalog.impl.logical;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.activej.serializer.BinarySerializer;
import io.activej.serializer.annotations.Deserialize;
import io.activej.serializer.annotations.Serialize;
import io.activej.serializer.annotations.SerializeClass;
import java.beans.PropertyChangeSupport;
import java.sql.Timestamp;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;
import lombok.Value;
import lombok.experimental.SuperBuilder;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.algebra.AlgCollation;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.IdBuilder;
import org.polypheny.db.catalog.catalogs.LogicalCatalog;
import org.polypheny.db.catalog.catalogs.LogicalRelationalCatalog;
import org.polypheny.db.catalog.entity.LogicalConstraint;
import org.polypheny.db.catalog.entity.LogicalDefaultValue;
import org.polypheny.db.catalog.entity.MaterializedCriteria;
import org.polypheny.db.catalog.entity.logical.IdentityColumn;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalForeignKey;
import org.polypheny.db.catalog.entity.logical.LogicalGenericKey;
import org.polypheny.db.catalog.entity.logical.LogicalIndex;
import org.polypheny.db.catalog.entity.logical.LogicalKey;
import org.polypheny.db.catalog.entity.logical.LogicalKey.EnforcementTime;
import org.polypheny.db.catalog.entity.logical.LogicalMaterializedView;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalPrimaryKey;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.logical.LogicalView;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.impl.CatalogRollback;
import org.polypheny.db.catalog.logistic.Collation;
import org.polypheny.db.catalog.logistic.ConstraintType;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.ForeignKeyOption;
import org.polypheny.db.catalog.logistic.IndexType;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.catalog.util.CatalogEvent;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.type.PolySerializable;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;

@Value
@SuperBuilder(toBuilder = true)
public class RelationalCatalog implements PolySerializable, LogicalRelationalCatalog {

    public BinarySerializer<RelationalCatalog> serializer = PolySerializable.buildSerializer( RelationalCatalog.class );
    @Serialize
    @JsonProperty
    public LogicalNamespace logicalNamespace;
    @Serialize
    @JsonProperty
    public Map<Long, @SerializeClass(subclasses = { LogicalView.class, LogicalTable.class, LogicalMaterializedView.class }) LogicalTable> tables;
    @Serialize
    @JsonProperty
    public Map<Long, LogicalColumn> columns;
    public Map<Long, AlgNode> nodes;
    public Map<Long, AlgCollation> collations;
    @Serialize
    @JsonProperty
    public Map<Long, LogicalIndex> indexes;
    // while keys "belong" to a specific table, they can reference other namespaces, atm they are place here, might change later
    @Serialize
    @JsonProperty
    public Map<Long, LogicalKey> keys;
    @Serialize
    @JsonProperty
    public Map<Long, LogicalConstraint> constraints;
    IdBuilder idBuilder = IdBuilder.getInstance();
    Set<Long> tablesFlaggedForDeletion = new HashSet<>();

    PropertyChangeSupport listeners = new PropertyChangeSupport( this );


    public RelationalCatalog( LogicalNamespace namespace ) {
        this( namespace, Map.of(), Map.of(), Map.of(), Map.of(), Map.of() );
    }


    public RelationalCatalog(
            @Deserialize("logicalNamespace") LogicalNamespace logicalNamespace,
            @Deserialize("tables") Map<Long, LogicalTable> tables,
            @Deserialize("columns") Map<Long, LogicalColumn> columns,
            @Deserialize("indexes") Map<Long, LogicalIndex> indexes,
            @Deserialize("keys") Map<Long, LogicalKey> keys,
            @Deserialize("constraints") Map<Long, LogicalConstraint> constraints ) {
        this.logicalNamespace = logicalNamespace;

        this.tables = new ConcurrentHashMap<>( tables );
        this.columns = new ConcurrentHashMap<>( columns );
        this.indexes = new ConcurrentHashMap<>( indexes );
        this.keys = new ConcurrentHashMap<>( keys );
        this.constraints = new ConcurrentHashMap<>( constraints );
        this.nodes = new ConcurrentHashMap<>();
        this.collations = new ConcurrentHashMap<>();
        listeners.addPropertyChangeListener( Catalog.getInstance().getChangeListener() );
    }


    public void change( CatalogEvent event, Object oldValue, Object newValue ) {
        listeners.firePropertyChange( event.name(), oldValue, newValue );
    }


    @Override
    public PolySerializable copy() {
        return PolySerializable.deserialize( serialize(), RelationalCatalog.class );
    }


    @Override
    public LogicalCatalog withLogicalNamespace( LogicalNamespace namespace ) {
        return toBuilder().logicalNamespace( namespace ).build();
    }


    @Override
    public LogicalTable addTable( String name, EntityType entityType, boolean modifiable ) {
        long id = idBuilder.getNewLogicalId();
        LogicalTable table = new LogicalTable( id, name, logicalNamespace.id, entityType, null, null, modifiable );
        tables.put( id, table );
        change( CatalogEvent.LOGICAL_REL_ENTITY_CREATED, null, id );
        return table;
    }


    @Override
    public LogicalView addView( String name, long namespaceId, boolean modifiable, AlgNode definition, AlgCollation algCollation, Map<Long, List<Long>> underlyingTables, List<Long> connectedViews, AlgDataType fieldList, String query, QueryLanguage language ) {
        long id = idBuilder.getNewLogicalId();

        LogicalView view = new LogicalView( id, name, namespaceId, EntityType.VIEW, query, underlyingTables, language );

        tables.put( id, view );
        nodes.put( id, definition );
        collations.put( id, algCollation );
        change( CatalogEvent.VIEW_CREATED, null, id );
        return view;
    }


    @Override
    public LogicalMaterializedView addMaterializedView( final String name, long namespaceId, AlgNode definition, AlgCollation algCollation, Map<Long, List<Long>> underlyingTables, AlgDataType fieldList, MaterializedCriteria materializedCriteria, String query, QueryLanguage language, boolean ordered ) {
        long id = idBuilder.getNewLogicalId();

        LogicalMaterializedView materializedViewTable = new LogicalMaterializedView(
                id,
                name,
                namespaceId,
                query,
                underlyingTables,
                language,
                materializedCriteria,
                ordered
        );

        tables.put( id, materializedViewTable );
        nodes.put( id, definition );
        collations.put( id, algCollation );
        change( CatalogEvent.MATERIALIZED_VIEW_CREATED, null, id );
        return materializedViewTable;
    }


    @Override
    public void renameTable( long tableId, String name ) {
        tables.put( tableId, tables.get( tableId ).toBuilder().name( name ).build() );
        change( CatalogEvent.LOGICAL_REL_ENTITY_RENAMED, tableId, name );
    }


    @Override
    public void setTableModifiable( long tableId, boolean modifiable ) {
        tables.put( tableId, tables.get( tableId ).toBuilder().modifiable( modifiable ).build() );
        change( CatalogEvent.LOGICAL_REL_ENTITY_MODIFIABILITY_CHANGED, tableId, modifiable );
    }


    @Override
    public void setSynchronizedSourceEntity( long tableId, Long sourceEntityId ) {
        tables.put( tableId, tables.get( tableId ).toBuilder().synchronizedSourceEntityId( sourceEntityId ).build() );
        change( CatalogEvent.LOGICAL_REL_ENTITY_SYNCHRONIZED_SOURCE_CHANGED, tableId, sourceEntityId );
    }


    @Override
    public void deleteTable( long tableId ) {
        tables.get( tableId ).getColumnIds().forEach( columns::remove );
        tables.remove( tableId );
        change( CatalogEvent.LOGICAL_REL_ENTITY_DROPPED, tableId, null );
    }


    @Override
    public void setPrimaryKey( long tableId, @Nullable Long keyId ) {
        Long previous = tables.get( tableId ).primaryKey;
        if ( previous != null && !previous.equals( keyId ) && keys.get( previous ) instanceof LogicalPrimaryKey pk ) {
            keys.put( previous, pk.key );
        }
        // we temporarily can remove the primary, to clean-up old primaries before adding a new one
        tables.computeIfPresent( tableId, ( k, oldTable ) -> oldTable.toBuilder().primaryKey( keyId ).build() );

        if ( keyId != null ) {
            keys.put( keyId, new LogicalPrimaryKey( keys.get( keyId ) ) );
        }

        change( CatalogEvent.PRIMARY_KEY_CREATED, tableId, keyId );
    }


    @Override
    public LogicalIndex addIndex( long tableId, List<Long> columnIds, boolean unique, String method, String methodDisplayName, long adapterId, IndexType type, String indexName, Map<String, String> options ) {
        long keyId = getOrAddKey( tableId, columnIds, EnforcementTime.ON_QUERY );
        if ( unique ) {
            // TODO: Check if the current values are unique
        }
        long id = idBuilder.getNewIndexId();
        LogicalIndex index = new LogicalIndex(
                id,
                indexName,
                unique,
                method,
                methodDisplayName,
                type,
                adapterId,
                keyId,
                Objects.requireNonNull( keys.get( keyId ) ),
                null,
                options );
        synchronized ( this ) {
            indexes.put( id, index );
        }
        listeners.firePropertyChange( "index", null, keyId );
        change( CatalogEvent.INDEX_CREATED, null, id );
        return index;
    }


    private long getOrAddKey( long tableId, List<Long> columnIds, EnforcementTime enforcementTime ) {
        return getKey( tableId, columnIds, enforcementTime )
                .orElseGet( () -> addKey( tableId, columnIds, enforcementTime ) );
    }


    private Optional<Long> getKey( long tableId, List<Long> columnIds, EnforcementTime enforcementTime ) {
        // Read the live catalog: a CREATE TABLE can add several objects before publishing a snapshot.
        return keys.values().stream()
                .filter( key -> key.entityId == tableId && key.enforcementTime == enforcementTime && key.fieldIds.equals( columnIds ) )
                .map( key -> key.id )
                .min( Long::compare );
    }


    private long addKey( long tableId, List<Long> columnIds, EnforcementTime enforcementTime ) {
        LogicalTable table = Objects.requireNonNull( tables.get( tableId ) );
        long id = idBuilder.getNewKeyId();
        LogicalKey key = new LogicalGenericKey( id, table.id, table.namespaceId, columnIds, enforcementTime );
        synchronized ( this ) {
            keys.put( id, key );
        }
        change( CatalogEvent.KEY_CREATED, null, id );
        return id;
    }


    @Override
    public void setIndexPhysicalName( long indexId, String physicalName ) {
        indexes.put( indexId, indexes.get( indexId ).toBuilder().physicalName( physicalName ).build() );
        change( CatalogEvent.INDEX_CREATED, indexId, physicalName );
    }


    @Override
    public void deleteIndex( long indexId ) {
        LogicalIndex removed = indexes.remove( indexId );
        if ( removed != null ) {
            deleteKeyIfNoLongerUsed( removed.keyId );
        }
        change( CatalogEvent.INDEX_DROPPED, indexId, null );
    }


    @Override
    public void deleteKey( long id ) {
        keys.remove( id );
        change( CatalogEvent.KEY_DROPPED, id, null );
    }


    @Override
    public LogicalColumn addColumn( String name, long tableId, int position, PolyType type, PolyType collectionsType, Integer length, Integer scale, Integer dimension, Integer cardinality, boolean nullable, boolean elementsNullable, Collation collation ) {
        long id = idBuilder.getNewFieldId();
        LogicalColumn column = new LogicalColumn( id, name, tableId, logicalNamespace.id, position, type, collectionsType, length, scale, dimension, cardinality, nullable, elementsNullable, collation, null );
        columns.put( id, column );
        change( CatalogEvent.LOGICAL_REL_FIELD_CREATED, null, id );
        return column;
    }


    @Override
    public void renameColumn( long columnId, String name ) {
        columns.put( columnId, columns.get( columnId ).toBuilder().name( name ).build() );
        change( CatalogEvent.LOGICAL_REL_FIELD_RENAMED, columnId, name );
    }


    @Override
    public void setColumnPosition( long columnId, int position ) {
        columns.put( columnId, columns.get( columnId ).toBuilder().position( position ).build() );
        change( CatalogEvent.LOGICAL_REL_FIELD_POSITION_CHANGED, columnId, position );
    }


    @Override
    public void setColumnType( long columnId, PolyType type, PolyType collectionsType, Integer length, Integer scale, Integer dimension, Integer cardinality, Boolean elementsNullable ) {
        if ( scale != null && scale > length ) {
            throw new RuntimeException( "Invalid scale! Scale can not be larger than length." );
        }

        LogicalColumn column = columns.get( columnId );
        IdentityColumn identity = column.getIdentity();
        LogicalDefaultValue defaultValue = column.defaultValue;
        if ( identity != null ) {
            if ( collectionsType != null ) {
                throw new GenericRuntimeException( "An identity column requires a scalar integer type." );
            }
            identity.validateType( type );
            defaultValue = LogicalDefaultValue.forIdentity( columnId, type, identity );
        }
        columns.put( columnId, column.toBuilder()
                .type( type ).collectionsType( collectionsType ).length( length ).scale( scale )
                .dimension( dimension ).cardinality( cardinality ).elementsNullable( elementsNullable )
                .defaultValue( defaultValue ).build() );
        change( CatalogEvent.LOGICAL_REL_FIELD_TYPE_CHANGED, columnId, type );
    }


    @Override
    public void setNullable( long columnId, boolean nullable ) {
        LogicalColumn column = columns.get( columnId );
        if ( nullable && column.getIdentity() != null ) {
            throw new GenericRuntimeException( "An identity column cannot allow NULL." );
        }
        columns.put( columnId, column.toBuilder().nullable( nullable ).build() );
        change( CatalogEvent.LOGICAL_REL_FIELD_NULLABILITY_CHANGED, columnId, nullable );
    }


    @Override
    public void setCollation( long columnId, Collation collation ) {
        columns.put( columnId, columns.get( columnId ).toBuilder().collation( collation ).build() );
        change( CatalogEvent.LOGICAL_REL_FIELD_COLLATION_CHANGED, columnId, collation );
    }


    @Override
    public void deleteColumn( long columnId ) {
        columns.remove( columnId );
        change( CatalogEvent.LOGICAL_REL_FIELD_DROPPED, columnId, null );
    }


    @Override
    public LogicalColumn setDefaultValue( long columnId, PolyType type, PolyValue defaultValue ) {
        LogicalColumn previous = columns.get( columnId );
        if ( previous.getIdentity() != null ) {
            throw new GenericRuntimeException( "An identity column cannot have a separate default value." );
        }
        LogicalColumn column = previous.toBuilder().defaultValue( new LogicalDefaultValue( columnId, type, defaultValue, "defaultValue" ) ).build();
        columns.put( columnId, column );
        change( CatalogEvent.LOGICAL_REL_FIELD_DEFAULT_VALUE_CHANGED, columnId, defaultValue );
        return column;
    }


    @Override
    public void deleteDefaultValue( long columnId ) {
        LogicalColumn column = columns.get( columnId );
        if ( column.getIdentity() != null ) {
            throw new GenericRuntimeException( "Use DROP IDENTITY to remove identity generation." );
        }
        columns.put( columnId, column.toBuilder().defaultValue( null ).build() );
        change( CatalogEvent.LOGICAL_REL_FIELD_DEFAULT_VALUE_DROPPED, columnId, null );
    }


    @Override
    public LogicalColumn setIdentity( long columnId, IdentityColumn identity ) {
        LogicalColumn column = columns.get( columnId );
        if ( identity == null && column.getIdentity() == null ) {
            return column;
        }
        if ( identity != null ) {
            identity.validateType( column.type );
            if ( column.collectionsType != null || column.nullable ) {
                throw new GenericRuntimeException( "Identity generation requires a non-null scalar integer column." );
            }
            if ( column.getLiteralDefaultValue() != null ) {
                throw new GenericRuntimeException( "An identity column cannot have a separate default value." );
            }
        }
        LogicalDefaultValue generatedDefault = identity == null ? null : LogicalDefaultValue.forIdentity( column.id, column.type, identity );
        LogicalColumn changedColumn = column.toBuilder().defaultValue( generatedDefault ).build();
        columns.put( columnId, changedColumn );
        change( CatalogEvent.LOGICAL_REL_FIELD_IDENTITY_CHANGED, column.getIdentity(), identity );
        return changedColumn;
    }


    @Override
    public void addPrimaryKey( long tableId, List<Long> columnIds, Statement statement ) {
        setPrimaryKeyColumns( tableId, columnIds );
    }


    @Override
    public void addPrimaryKeyRefresh( long tableId, List<Long> columnIds, Statement statement ) {
        setPrimaryKeyColumns( tableId, columnIds );
    }


    private void setPrimaryKeyColumns( long tableId, List<Long> columnIds ) {
        if ( columnIds.stream().anyMatch( id -> columns.get( id ).nullable ) ) {
            throw new GenericRuntimeException( "Primary key is not allowed to use nullable columns." );
        }

        // Check if there is already a primary key defined for this table and if so, delete it.
        LogicalTable table = tables.get( tableId );

        if ( table.primaryKey != null ) {
            deletePrimaryKey( tableId );
        }
        long keyId = getOrAddKey( tableId, columnIds, EnforcementTime.ON_QUERY );
        setPrimaryKey( tableId, keyId );

        change( CatalogEvent.PRIMARY_KEY_CREATED, tableId, keyId );
    }


    private Stream<LogicalForeignKey> referencingForeignKeys( long keyId ) {
        var catalog = Catalog.getInstance();
        var others = Catalog.snapshot().getNamespaces( null ).stream()
                .filter( ns -> ns.dataModel == DataModel.RELATIONAL && ns.id != logicalNamespace.id )
                .map( ns -> catalog.getLogicalRel( ns.id ) );
        return Stream.concat( Stream.of( this ), others )
                .flatMap( logical -> logical.getKeys().values().stream() )
                .filter( key -> key instanceof LogicalForeignKey fk && fk.referencedKeyId == keyId )
                .map( key -> (LogicalForeignKey) key );
    }


    /**
     * Check if the specified key is used as primary key, index or constraint. If so, this is a NoOp. If it is not used, the key is deleted.
     */
    private void deleteKeyIfNoLongerUsed( Long keyId ) {
        if ( keyId == null ) {
            return;
        }
        LogicalKey key = keys.get( keyId );
        if ( key == null ) {
            return;
        }
        LogicalTable table = tables.get( key.entityId );
        if ( table.primaryKey != null && table.primaryKey.equals( keyId ) ) {
            return;
        }
        if ( constraints.values().stream().anyMatch( c -> c.keyId == keyId ) ) {
            return;
        }
        if ( key instanceof LogicalForeignKey || referencingForeignKeys( keyId ).findAny().isPresent() ) {
            return;
        }
        if ( indexes.values().stream().anyMatch( i -> i.keyId == keyId ) ) {
            return;
        }
        synchronized ( this ) {
            keys.remove( keyId );
        }
        change( CatalogEvent.KEY_DROPPED, keyId, null );
    }


    @Override
    public boolean retainForeignKeyTarget( LogicalKey target, boolean retiringPrimary, @Nullable LogicalIndex retiringIndex ) {
        List<LogicalForeignKey> incoming = referencingForeignKeys( target.id ).toList();
        if ( incoming.isEmpty() ) {
            return true;
        }
        Set<Long> supported = new HashSet<>();
        LogicalTable table = tables.get( target.entityId );
        if ( !retiringPrimary && table.primaryKey != null ) {
            supported.add( table.primaryKey );
        }
        constraints.values().stream().filter( c -> c.type == ConstraintType.UNIQUE && c.key.entityId == table.id )
                .forEach( c -> supported.add( c.keyId ) );
        indexes.values().stream().filter( i -> i.unique && i.key.entityId == table.id && (retiringIndex == null || i.id != retiringIndex.id) )
                .forEach( i -> supported.add( i.keyId ) );
        if ( supported.contains( target.id ) ) {
            return true;
        }
        // Index order matters for scans. Uniqueness of the complete tuple holds for every permutation.
        Set<Long> fields = Set.copyOf( target.fieldIds );
        Optional<Long> replacement = supported.stream().filter( id -> Set.copyOf( keys.get( id ).fieldIds ).equals( fields ) ).min( Long::compare );
        if ( replacement.isEmpty() ) {
            return false;
        }
        for ( LogicalForeignKey fk : incoming ) {
            Catalog.getInstance().getLogicalRel( fk.namespaceId ).rebindForeignKey( fk.id, replacement.get() );
        }
        deleteKeyIfNoLongerUsed( target.id );
        return true;
    }


    @Override
    public synchronized void rebindForeignKey( long foreignKeyId, long targetKeyId ) {
        LogicalForeignKey old = (LogicalForeignKey) keys.get( foreignKeyId );
        LogicalForeignKey updated = new LogicalForeignKey( old.id, old.name, old.entityId, old.namespaceId, targetKeyId,
                old.referencedKeyEntityId, old.referencedKeyNamespaceId, old.fieldIds, old.referencedKeyFieldIds, old.updateRule, old.deleteRule );
        keys.put( old.id, updated );
        constraints.replaceAll( ( id, c ) -> c.keyId == old.id ? new LogicalConstraint( c.id, c.keyId, c.type, c.name, updated ) : c );
        change( CatalogEvent.FOREIGN_KEY_REBOUND, old.referencedKeyId, targetKeyId );
    }


    @Override
    public long addForeignKey( long tableId, List<Long> columnIds, long referencesTableId, List<Long> referencesIds, String constraintName, ForeignKeyOption onUpdate, ForeignKeyOption onDelete ) {
        return addForeignKey( tableId, columnIds, referencesTableId, referencesIds, constraintName, onUpdate, onDelete, false );
    }


    @Override
    public long addForeignKeyRefresh( long tableId, List<Long> columnIds, long referencesTableId, List<Long> referencesIds, String constraintName, ForeignKeyOption onUpdate, ForeignKeyOption onDelete ) {
        return addForeignKey( tableId, columnIds, referencesTableId, referencesIds, constraintName, onUpdate, onDelete, true );
    }


    private long addForeignKey( long tableId, List<Long> columnIds, long referencesTableId, List<Long> referencesIds, String constraintName, ForeignKeyOption onUpdate, ForeignKeyOption onDelete, boolean refresh ) {
        if ( tableId == referencesTableId ) {
            throw new GenericRuntimeException( "A foreign key can not reference the same table." );
        }

        if ( columnIds.isEmpty() || columnIds.size() != referencesIds.size()
                || new HashSet<>( columnIds ).size() != columnIds.size() || new HashSet<>( referencesIds ).size() != referencesIds.size() ) {
            throw new GenericRuntimeException( "Foreign key columns and referenced columns must form equally sized lists of distinct columns." );
        }
        LogicalTable table = tables.get( tableId );
        Snapshot snapshot = Catalog.snapshot();
        List<LogicalKey> childKeys = refresh
                ? keys.values().stream().filter( key -> key.entityId == referencesTableId ).toList()
                : snapshot.rel().getTableKeys( referencesTableId );

        for ( LogicalKey refKey : childKeys ) {
            if ( refKey.fieldIds.size() != referencesIds.size() || !refKey.fieldIds.containsAll( referencesIds ) ) {
                continue;
            }
            if ( !refresh && !snapshot.rel().isPrimaryKey( refKey.id )
                    && snapshot.rel().getConstraints( refKey ).stream().noneMatch( constraint -> constraint.type == ConstraintType.UNIQUE )
                    && snapshot.rel().getIndexes( refKey ).stream().noneMatch( index -> index.unique ) ) {
                continue;
            }
            int i = 0;
            for ( long referencedColumnId : referencesIds ) {
                LogicalColumn referencingColumn = refresh
                        ? Objects.requireNonNull( columns.get( columnIds.get( i++ ) ) )
                        : snapshot.rel().getColumn( columnIds.get( i++ ) ).orElseThrow();
                LogicalColumn referencedColumn = refresh
                        ? Objects.requireNonNull( columns.get( referencedColumnId ) )
                        : snapshot.rel().getColumn( referencedColumnId ).orElseThrow();
                if ( referencedColumn.type != referencingColumn.type ) {
                    throw new GenericRuntimeException( "The data type of the referenced columns does not match the data type of the referencing column: %s != %s", referencingColumn.type.name(), referencedColumn.type );
                }
            }
            return addForeignKey( constraintName, table, refKey.id, refKey.entityId, refKey.namespaceId, columnIds, referencesIds, onUpdate, onDelete );
        }

        if ( refresh ) {
            int i = 0;
            for ( long referencedColumnId : referencesIds ) {
                LogicalColumn referencingColumn = Objects.requireNonNull( columns.get( columnIds.get( i++ ) ) );
                LogicalColumn referencedColumn = Objects.requireNonNull( columns.get( referencedColumnId ) );
                if ( referencedColumn.type != referencingColumn.type ) {
                    throw new GenericRuntimeException( "The data type of the referenced columns does not match the data type of the referencing column: %s != %s", referencingColumn.type.name(), referencedColumn.type );
                }
            }
            long referencedKeyId = getOrAddKey( referencesTableId, referencesIds, EnforcementTime.ON_QUERY );
            LogicalTable referencedTable = Objects.requireNonNull( tables.get( referencesTableId ) );
            return addForeignKey( constraintName, table, referencedKeyId, referencedTable.id, referencedTable.namespaceId, columnIds, referencesIds, onUpdate, onDelete );
        }
        throw new GenericRuntimeException( "Referenced columns are not defined as UNIQUE, which is required for foreign keys." );

    }


    private long addForeignKey(
            String constraintName,
            LogicalTable table,
            long referencedKeyId,
            long referencedTableId,
            long referencedNamespaceId,
            List<Long> columnIds,
            List<Long> referencesIds,
            ForeignKeyOption onUpdate,
            ForeignKeyOption onDelete ) {
        // The constraint identity is distinct even when two FKs have identical local columns.
        long keyId = idBuilder.getNewKeyId();
        LogicalForeignKey key = new LogicalForeignKey(
                keyId,
                constraintName,
                table.id,
                table.namespaceId,
                referencedKeyId,
                referencedTableId,
                referencedNamespaceId,
                columnIds,
                referencesIds,
                onUpdate,
                onDelete );
        synchronized ( this ) {
            checkConstraintName( table.id, constraintName, null );
            keys.put( keyId, key );
            change( CatalogEvent.KEY_CREATED, null, keyId );
            change( CatalogEvent.FOREIGN_KEY_CREATED, null, keyId );
        }
        return keyId;
    }


    private void checkConstraintName( long tableId, String name, @Nullable Long ownForeignKeyId ) {
        boolean duplicate = constraints.values().stream().anyMatch( c -> c.key.entityId == tableId && c.name.equals( name ) )
                || keys.values().stream().anyMatch( key -> key instanceof LogicalForeignKey fk && fk.entityId == tableId
                        && fk.name.equals( name ) && !Objects.equals( fk.id, ownForeignKeyId ) );
        if ( duplicate ) {
            throw new GenericRuntimeException( "Constraint %s already exists on %s.", name, tables.get( tableId ).name );
        }
    }


    @Override
    public void addUniqueConstraint( long tableId, String constraintName, List<Long> columnIds, Statement statement ) {
        addConstraint( tableId, constraintName, columnIds, ConstraintType.UNIQUE, statement );
    }


    @Override
    public synchronized long addConstraint( long tableId, String constraintName, List<Long> columnIds, ConstraintType type, Statement statement ) {
        checkConstraintName( tableId, constraintName, null );
        return addConstraintRecord( tableId, constraintName, getOrAddKey( tableId, columnIds, EnforcementTime.ON_QUERY ), type, statement );
    }


    @Override
    public synchronized long addConstraint( long tableId, String constraintName, long keyId, ConstraintType type, Statement statement ) {
        checkConstraintName( tableId, constraintName, type == ConstraintType.FOREIGN ? keyId : null );
        return addConstraintRecord( tableId, constraintName, keyId, type, statement );
    }


    private long addConstraintRecord( long tableId, String constraintName, long keyId, ConstraintType type, Statement statement ) {
        long id = idBuilder.getNewConstraintId();
        LogicalConstraint constraint = new LogicalConstraint( id, keyId, type, constraintName, Objects.requireNonNull( keys.get( keyId ) ) );
        constraints.put( id, constraint );
        change( CatalogEvent.CONSTRAINT_CREATED, null, id );
        statement.getTransaction().addNewConstraint( tableId, constraint );
        return id;
    }


    @Override
    public void deletePrimaryKey( long tableId ) {
        LogicalTable table = tables.get( tableId );

        // TODO: Check if the currently stored values are unique
        if ( table.primaryKey != null ) {
            if ( !retainForeignKeyTarget( keys.get( table.primaryKey ), true, null ) ) {
                throw new GenericRuntimeException( "A foreign key requires this primary key to be unique." );
            }
            setPrimaryKey( tableId, null );
            deleteKeyIfNoLongerUsed( table.primaryKey );
        }
        change( CatalogEvent.PRIMARY_KEY_DROPPED, tableId, null );
    }


    @Override
    public void deleteForeignKey( long foreignKeyId ) {
        List<Long> removed;
        synchronized ( this ) {
            LogicalForeignKey fk = (LogicalForeignKey) keys.get( foreignKeyId );
            // Older catalogs stored FOREIGN as the constraint name. Its key ID is authoritative.
            removed = constraints.values().stream().filter( c -> c.type == ConstraintType.FOREIGN && c.keyId == fk.id ).map( c -> c.id ).toList();
            removed.forEach( constraints::remove );
            // An index or another constraint can still depend on the underlying column key.
            keys.put( fk.id, new LogicalGenericKey( fk.id, fk.entityId, fk.namespaceId, fk.fieldIds, fk.enforcementTime ) );
            deleteKeyIfNoLongerUsed( fk.id );
        }
        removed.forEach( id -> change( CatalogEvent.CONSTRAINT_DROPPED, id, null ) );
        change( CatalogEvent.FOREIGN_KEY_DROPPED, foreignKeyId, null );
    }


    @Override
    public synchronized void deleteForeignKeyRefresh( long foreignKeyId ) {
        if ( keys.get( foreignKeyId ) instanceof LogicalForeignKey ) {
            deleteForeignKey( foreignKeyId );
        }
    }


    @Override
    public void deleteConstraint( long constraintId ) {
        LogicalConstraint logicalConstraint = constraints.get( constraintId );
        if ( logicalConstraint == null ) {
            return;
        }
        synchronized ( this ) {
            constraints.remove( logicalConstraint.id );
        }
        deleteKeyIfNoLongerUsed( logicalConstraint.keyId );
        change( CatalogEvent.CONSTRAINT_DROPPED, constraintId, null );
    }


    @Override
    public void updateMaterializedViewRefreshTime( long materializedViewId ) {

        LogicalMaterializedView old = (LogicalMaterializedView) tables.get( materializedViewId );

        MaterializedCriteria materializedCriteria = old.getMaterializedCriteria().copy();
        materializedCriteria.setLastUpdate( new Timestamp( System.currentTimeMillis() ) );

        synchronized ( this ) {
            tables.put( materializedViewId, old.toBuilder().materializedCriteria( materializedCriteria ).build() );
        }
        change( CatalogEvent.MATERIALIZED_VIEW_UPDATED, materializedViewId, null );
    }


    @Override
    public void flagTableForDeletion( long tableId, boolean flag ) {
        if ( flag ) {
            tablesFlaggedForDeletion.add( tableId );
        } else {
            tablesFlaggedForDeletion.remove( tableId );
        }
    }


    @Override
    public boolean isTableFlaggedForDeletion( long tableId ) {
        return tablesFlaggedForDeletion.contains( tableId );
    }


    public void setNodeAndCollation( long id, AlgNode node, AlgCollation collation ) {
        this.nodes.put( id, node );
        this.collations.put( id, collation );
    }


    @Override
    public void captureRollback( CatalogRollback state ) {
        state.capture( tables );
        state.capture( columns );
        state.capture( nodes );
        state.capture( collations );
        state.capture( indexes );
        state.capture( keys );
        state.capture( constraints );
        state.capture( tablesFlaggedForDeletion );
    }

}
