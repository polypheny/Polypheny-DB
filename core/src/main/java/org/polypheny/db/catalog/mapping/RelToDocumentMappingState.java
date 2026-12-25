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

package org.polypheny.db.catalog.mapping;

import java.util.Comparator;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import org.polypheny.db.catalog.mapping.binding.RelToDocumentMappingBinding;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentMappingRulesValidator;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.LogicalAdapter;
import org.polypheny.db.catalog.entity.LogicalAdapter.AdapterType;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.logical.LogicalCollection;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.ddl.RelToDocumentMappingUpdate;

/**
 * Catalog state for a document target borrowing one registered relational allocation.
 */
public record RelToDocumentMappingState( LogicalAdapter adapter, SchemaMapping mapping, LogicalNamespace namespace,
                                         LogicalCollection collection, LogicalTable sourceTable, AllocationEntity sourceAllocation, PhysicalTable physical,
                                         RelToDocumentMappingBinding binding, String revision, String readOnlyReason, String removalBlockedReason ) {

    public static RelToDocumentMappingState draft( Catalog catalog, long adapterId, long sourceAllocationId, long targetNamespaceId ) {
        var snapshot = catalog.getSnapshot();
        var source = snapshot.alloc().getAllocations().stream().filter( allocation -> allocation.id == sourceAllocationId && allocation.adapterId == adapterId )
                .findFirst().orElseThrow( () -> MappingError.Missing.sourceAllocation( -1, sourceAllocationId ) );
        var namespace = documentNamespace( snapshot, targetNamespaceId );
        var adapterCatalog = catalog.getAdapterCatalog( adapterId ).orElseThrow( () -> MappingError.Missing.adapterCatalog( adapterId ) );
        var temporary = new SchemaMapping( -1, "New mapping", MappingKind.PHYSICAL_TO_LOGICAL, null, -1,
                DataModel.RELATIONAL, DataModel.DOCUMENT, List.of(), source.id, Map.of(), true );
        var binding = RelToDocumentMappingBinding.create( temporary, source, adapterCatalog );
        var physical = (PhysicalTable) adapterCatalog.physicals.get( binding.physicalEntityId() ).normalize();
        var adapter = snapshot.getAdapter( adapterId ).orElseThrow( () -> MappingError.Missing.adapter( adapterId ) );
        String label = SchemaMappingManager.availableDefaultMappingName( snapshot.mappings().getMappings(), adapter.uniqueName, physical.name );
        String base = physical.name.replaceAll( "[^a-zA-Z0-9_]", "_" );
        if ( base.isEmpty() || Character.isDigit( base.charAt( 0 ) ) ) {
            base = "source_" + base;
        }
        base = base.substring( 0, Math.min( base.length(), SchemaMappingManager.IDENTIFIER_MAX_LENGTH - 16 ) ) + "_mapped";
        String name = base;
        for ( int suffix = 2; snapshot.doc().getCollection( namespace.id, name ).isPresent(); suffix++ ) {
            name = base + "_" + suffix;
        }
        List<MappingRule> rules = defaultRules( physical );
        var mapping = new SchemaMapping( -1, label, temporary.kind(), null, -1, temporary.sourceModel(), temporary.targetModel(), rules, source.id, Map.of(), true );
        return resolve( catalog, mapping, new LogicalCollection( -1, name, namespace.id, EntityType.SOURCE, false ) );
    }


    private static List<MappingRule> defaultRules( PhysicalTable physical ) {
        List<MappingRule> rules = new ArrayList<>();
        var names = new HashSet<String>();
        for ( var column : physical.columns.stream().sorted( Comparator.comparingInt( field -> field.position ) ).toList() ) {
            if ( column.collectionsType != null || !RelToDocumentCopyColumnMappingRule.SUPPORTED_SOURCE_TYPES.contains( column.type ) ) {
                continue;
            }
            String base = column.name.replaceAll( "[^a-zA-Z0-9_]", "_" );
            if ( base.isEmpty() || base.matches( "[0-9]+" ) ) {
                base = "column_" + column.id;
            }
            base = base.substring( 0, Math.min( base.length(), 240 ) );
            String name = base;
            for ( int suffix = 2; !names.add( name ); suffix++ ) {
                name = base + "_" + suffix;
            }
            rules.add( new RelToDocumentCopyColumnMappingRule( column.id, List.of( name ), null ) );
        }
        return rules;
    }


    public static RelToDocumentMappingState load( Catalog catalog, long mappingId ) {
        var snapshot = catalog.getSnapshot();
        var mapping = snapshot.mappings().getMapping( mappingId ).orElseThrow( () -> MappingError.Missing.mapping( mappingId ) );
        RelToDocumentMappingRulesValidator.validateMapping( mapping );
        var collection = snapshot.doc().getCollection( mapping.targetEntityId() ).orElseThrow( () -> MappingError.Missing.collection( mapping.targetEntityId() ) );
        return resolve( catalog, mapping, collection );
    }


    private static RelToDocumentMappingState resolve( Catalog catalog, SchemaMapping mapping, LogicalCollection collection ) {
        var snapshot = catalog.getSnapshot();
        var namespace = snapshot.getNamespace( collection.namespaceId ).orElseThrow( MappingError.Missing::targetNamespace );
        var sources = SchemaMappingManager.sourceAllocations( snapshot, mapping );
        if ( sources.size() != 1 ) {
            throw MappingError.Missing.sourceAllocation( mapping.id(), mapping.sourceAllocationId() );
        }
        var source = sources.get( 0 );
        var adapter = snapshot.getAdapter( source.adapterId ).orElseThrow( () -> MappingError.Missing.adapter( source.adapterId ) );
        var table = snapshot.rel().getTable( source.logicalId ).orElseThrow( () -> MappingError.Missing.target( mapping.id(), source.logicalId ) );
        var adapterCatalog = catalog.getAdapterCatalog( source.adapterId ).orElseThrow( () -> MappingError.Missing.adapterCatalog( source.adapterId ) );
        var binding = RelToDocumentMappingBinding.create( mapping, source, adapterCatalog );
        var physical = (PhysicalTable) adapterCatalog.physicals.get( binding.physicalEntityId() ).normalize();
        String reason = adapter.type != AdapterType.SOURCE || table.entityType != EntityType.SOURCE || table.modifiable
                || collection.entityType != EntityType.SOURCE || collection.modifiable || namespace.hidden
                ? "Only read-only relational sources and visible document targets can be mapped here." : null;
        String removalReason = mapping.id() < 0 ? null : SchemaMappingManager.removalBlockedReason( catalog, mapping );
        var columnRevisions = physical.columns.stream().sorted( Comparator.comparingInt( column -> column.position ) )
                .map( column -> MappingRevision.of( column.id, column.name, column.logicalName, column.position, column.type,
                        column.collectionsType, column.length, column.scale, column.dimension, column.cardinality, column.nullable,
                        column.elementsNullable, column.collation, column.defaultValue ) ).toList();
        var targetAllocations = snapshot.alloc().getFromLogical( collection.id ).stream()
                .map( allocation -> List.of( allocation.id, allocation.logicalId, allocation.namespaceId, allocation.adapterId, allocation.placementId, allocation.partitionId ) ).toList();
        var revision = MappingRevision.of( mapping, namespace.id, namespace.name, namespace.caseSensitive, namespace.hidden,
                collection.id, collection.name, collection.namespaceId, collection.entityType, collection.modifiable, source.id, source.logicalId, source.namespaceId,
                source.placementId, source.partitionId, table.name, table.entityType, table.modifiable,
                physical.id, physical.namespaceId, physical.namespaceName, physical.name, physical.uniqueFieldIds, columnRevisions,
                adapter.id, adapter.adapterName, adapter.uniqueName, adapter.type, adapter.mode, new TreeMap<>( adapter.settings ),
                targetAllocations, snapshot.alloc().getPlacementsFromLogical( collection.id ),
                snapshot.alloc().getPartitionsFromLogical( collection.id ) );
        return new RelToDocumentMappingState( adapter, mapping, namespace, collection, table, source, physical, binding, revision, reason, removalReason );
    }


    public List<PhysicalColumn> sourceColumns() {
        return physical.columns;
    }


    public boolean editable() {
        return readOnlyReason == null;
    }


    public boolean removable() {
        return removalBlockedReason == null;
    }


    public void validateRevision( String expectedRevision ) {
        if ( !revision.equals( expectedRevision ) ) {
            throw MappingError.Revision.stale();
        }
    }


    public void validateRemoval( String expectedRevision ) {
        validateRevision( expectedRevision );
        if ( !removable() ) {
            throw MappingError.Conflict.removalBlocked( mapping.name(), removalBlockedReason, List.of( collection.name ) );
        }
    }


    public RelToDocumentMappingUpdate update() {
        return new RelToDocumentMappingUpdate( adapter.id, mapping.id(), revision, mapping.name(), collection.name, namespace.id,
                sourceAllocation.id, RelToDocumentMappingUpdate.columnsFrom( mapping.rules() ), RelToDocumentMappingUpdate.constantsFrom( mapping.rules() ) );
    }


    public RelToDocumentMappingUpdate validate( RelToDocumentMappingUpdate update, Snapshot snapshot ) {
        if ( update.adapterId() != adapter.id || update.mappingId() != mapping.id() ) {
            throw MappingError.Missing.resource();
        }
        validateRevision( update.expectedRevision() );
        if ( !editable() ) {
            throw MappingError.Unsupported.editor( readOnlyReason );
        }
        if ( update.sourceAllocationId() != sourceAllocation.id ) {
            throw MappingError.Algebra.allocationMismatch( mapping.id(), update.sourceAllocationId() );
        }
        var targetNamespace = documentNamespace( snapshot, update.targetNamespaceId() == null ? namespace.id : update.targetNamespaceId() );
        var rules = update.toMappingRules();
        for ( var column : update.columns() ) {
            if ( !binding.columns().containsKey( column.sourceColumnId() ) ) {
                throw MappingError.Missing.sourceField( mapping.id(), column.sourceColumnId(), sourceAllocation.id );
            }
        }
        Map<Long, AlgDataType> types = new HashMap<>();
        binding.columns().forEach( ( id, column ) -> types.put( id, column.getAlgDataType( AlgDataTypeFactory.DEFAULT ) ) );
        RelToDocumentMappingRulesValidator.validateSource( rules, types, AlgDataTypeFactory.DEFAULT );
        Map<String, String> errors = new LinkedHashMap<>();
        String label = update.mappingName() == null ? "" : update.mappingName().trim();
        if ( label.isEmpty() || label.length() > SchemaMappingManager.MAPPING_NAME_MAX_LENGTH ) {
            errors.put( "mappingName", SchemaMappingManager.mappingNameMessage() );
        } else if ( SchemaMappingManager.isMappingNameTaken( snapshot.mappings().getMappings(), label, mapping.id() ) ) {
            errors.put( "mappingName", "A mapping with this name already exists." );
        }
        String name = update.logicalCollectionName() == null ? "" : update.logicalCollectionName().trim();
        if ( name.isEmpty() || name.length() > SchemaMappingManager.IDENTIFIER_MAX_LENGTH || !name.matches( SchemaMappingManager.IDENTIFIER_PATTERN ) ) {
            errors.put( "logicalCollectionName", SchemaMappingManager.identifierMessage() );
        }
        name = targetNamespace.caseSensitive ? name : name.toLowerCase( Locale.ROOT );
        String targetName = name;
        if ( snapshot.doc().getCollections( targetNamespace.id, null ).stream().anyMatch( other -> other.id != collection.id
                && (targetNamespace.caseSensitive ? other.name.equals( targetName ) : other.name.equalsIgnoreCase( targetName )) ) ) {
            errors.put( "logicalCollectionName", "An entity with this name already exists in the namespace." );
        }
        if ( !errors.isEmpty() ) {
            throw MappingError.Validation.fields( errors );
        }
        if ( mapping.id() >= 0 && (targetNamespace.id != namespace.id || !name.equals( collection.name ) || !rules.equals( mapping.rules() )) ) {
            var dependencies = SchemaMappingManager.documentDependencies( snapshot, collection.id );
            if ( !dependencies.isEmpty() ) {
                throw MappingError.Conflict.schemaChangeBlocked( true, dependencies );
            }
        }
        return new RelToDocumentMappingUpdate( adapter.id, mapping.id(), revision, label, name, targetNamespace.id, sourceAllocation.id,
                RelToDocumentMappingUpdate.columnsFrom( rules ), RelToDocumentMappingUpdate.constantsFrom( rules ) );
    }


    private static LogicalNamespace documentNamespace( Snapshot snapshot, long namespaceId ) {
        var namespace = snapshot.getNamespace( namespaceId ).orElseThrow( MappingError.Missing::targetNamespace );
        if ( namespace.dataModel != DataModel.DOCUMENT || namespace.hidden ) {
            throw MappingError.Validation.fields( Map.of( "targetNamespaceId", "Choose a visible document namespace." ) );
        }
        return namespace;
    }

}
