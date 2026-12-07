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
                .orElse( addKey( tableId, columnIds, enforcementTime ) );
    }


    private Optional<Long> getKey( long tableId, List<Long> columnIds, EnforcementTime enforcementTime ) {
        return Catalog.snapshot()
                .rel()
                .getKeys( columnIds.stream().mapToLong( Long::longValue ).toArray() )
                .filter( k -> k.entityId == tableId )
                .filter( k -> k.enforcementTime == enforcementTime )
                .map( k -> k.id );
    }


    private long getOrAddKeyRefresh( long tableId, List<Long> columnIds, EnforcementTime enforcementTime ) {
        return getKeyRefresh( tableId, columnIds, enforcementTime )
                .orElse( addKey( tableId, columnIds, enforcementTime ) );
    }


    private Optional<Long> getKeyRefresh( long tableId, List<Long> columnIds, EnforcementTime enforcementTime ) {
        Set<Long> columnIdSet = new HashSet<>( columnIds );
        return keys.values().stream()
                .filter( k -> k.entityId == tableId )
                .filter( k -> k.enforcementTime == enforcementTime )
                .filter( k -> k.fieldIds.size() == columnIds.size() )
                .filter( k -> columnIdSet.containsAll( k.fieldIds ) )
                .map( k -> k.id )
                .findFirst();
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
        indexes.remove( indexId );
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
        addPrimaryKey( tableId, columnIds, false );
    }


    @Override
    public void addPrimaryKeyRefresh( long tableId, List<Long> columnIds, Statement statement ) {
        addPrimaryKey( tableId, columnIds, true );
    }


    private void addPrimaryKey( long tableId, List<Long> columnIds, boolean refresh ) {
        if ( columnIds.stream().anyMatch( id -> columns.get( id ).nullable ) ) {
            throw new GenericRuntimeException( "Primary key is not allowed to use nullable columns." );
        }

        // Check if there is already a primary key defined for this table and if so, delete it.
        LogicalTable table = tables.get( tableId );

        if ( table.primaryKey != null ) {
            if ( getKeyUniqueCount( table.primaryKey ) == 1 && isForeignKey( table.primaryKey ) ) {
                // This primary key is the only constraint for the uniqueness of this key.
                throw new GenericRuntimeException( "This key is referenced by at least one foreign key which requires this key to be unique. To drop this primary key, first drop the foreign keys or create a unique constraint." );
            }
            synchronized ( this ) {
                setPrimaryKey( tableId, null );
                deleteKeyIfNoLongerUsed( table.primaryKey );
            }
        }
        long keyId = refresh
                ? getOrAddKeyRefresh( tableId, columnIds, EnforcementTime.ON_QUERY )
                : getOrAddKey( tableId, columnIds, EnforcementTime.ON_QUERY );
        setPrimaryKey( tableId, keyId );

        change( CatalogEvent.PRIMARY_KEY_CREATED, tableId, keyId );
    }


    private boolean isForeignKey( long key ) {
        return keys.values().stream().anyMatch( k -> k instanceof LogicalForeignKey fk && fk.referencedKeyId == key )
                || Catalog.snapshot().rel().getForeignKeys().stream().anyMatch( fk -> fk.namespaceId != logicalNamespace.id && fk.referencedKeyId == key );
    }


    private boolean isPrimaryKey( long key ) {
        return keys.values().stream().filter( k -> k instanceof LogicalPrimaryKey ).map( k -> (LogicalPrimaryKey) k ).anyMatch( k -> k.id == key );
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
        if ( key instanceof LogicalForeignKey || isForeignKey( keyId ) ) {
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


    private long getKeyUniqueCount( long keyId ) {
        long count = 0;
        if ( Catalog.snapshot().rel().getPrimaryKey( keyId ).isPresent() ) {
            count++;
        }

        count += constraints.values().stream().filter( c -> c.keyId == keyId && c.type == ConstraintType.UNIQUE ).count();
        count += indexes.values().stream().filter( i -> i.keyId == keyId && i.unique ).count();

        return count;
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
            long referencedKeyId = getOrAddKeyRefresh( referencesTableId, referencesIds, EnforcementTime.ON_QUERY );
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
            boolean duplicate = keys.values().stream().anyMatch( k -> k.entityId == table.id && k instanceof LogicalForeignKey fk
                    && fk.name.equals( constraintName ) )
                    || constraints.values().stream().anyMatch( c -> c.key.entityId == table.id && c.name.equals( constraintName ) );
            if ( duplicate ) {
                throw new GenericRuntimeException( "Constraint %s already exists on %s.", constraintName, table.name );
            }
            keys.put( keyId, key );
            change( CatalogEvent.KEY_CREATED, null, keyId );
            change( CatalogEvent.FOREIGN_KEY_CREATED, null, keyId );
        }
        return keyId;
    }


    @Override
    public void addUniqueConstraint( long tableId, String constraintName, List<Long> columnIds, Statement statement ) {
        Optional<Long> keyId = getKey( tableId, columnIds, EnforcementTime.ON_QUERY );
        if ( keyId.isPresent() ) {
            // Check if there is already a unique constraint
            List<LogicalConstraint> logicalConstraints = constraints.values().stream()
                    .filter( c -> c.keyId == keyId.get() && c.type == ConstraintType.UNIQUE )
                    .toList();
            if ( !logicalConstraints.isEmpty() ) {
                throw new GenericRuntimeException( "There is already a unique constraint!" );
            }
        }
        long id = addConstraint( tableId, constraintName, columnIds, ConstraintType.UNIQUE, statement );
        statement.getTransaction().addNewConstraint( tableId, constraints.get( id ) );
    }


    @Override
    public long addConstraint( long tableId, String constraintName, List<Long> columnIds, ConstraintType type, Statement statement ) {
        long keyId = getOrAddKey( tableId, columnIds, EnforcementTime.ON_QUERY );
        return addConstraint( tableId, constraintName, keyId, type, statement );
    }


    @Override
    public long addConstraint( long tableId, String constraintName, long keyId, ConstraintType type, Statement statement ) {
        long id = idBuilder.getNewConstraintId();
        LogicalConstraint constraint = new LogicalConstraint( id, keyId, type, constraintName, Objects.requireNonNull( keys.get( keyId ) ) );
        synchronized ( this ) {
            constraints.put( id, constraint );
            change( CatalogEvent.CONSTRAINT_CREATED, null, id );
        }
        statement.getTransaction().addNewConstraint( tableId, constraint );
        return id;
    }


    @Override
    public void deletePrimaryKey( long tableId ) {
        LogicalTable table = tables.get( tableId );

        // TODO: Check if the currently stored values are unique
        if ( table.primaryKey != null ) {
            // Check if this primary key is required to maintain to uniqueness
            // CatalogCombinedKey key = getCombinedKey( table.primaryKey );
            if ( isForeignKey( table.primaryKey ) ) {
                if ( getKeyUniqueCount( table.primaryKey ) < 2 ) {
                    throw new GenericRuntimeException( "This key is referenced by at least one foreign key which requires this key to be unique. To drop this primary key either drop the foreign key or create a unique constraint." );
                }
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
