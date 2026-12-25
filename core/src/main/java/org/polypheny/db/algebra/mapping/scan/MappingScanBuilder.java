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

package org.polypheny.db.algebra.mapping.scan;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.polypheny.db.adapter.Adapter;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.logical.document.LogicalDocumentMappingTransform;
import org.polypheny.db.algebra.logical.document.LogicalDocumentUnion;
import org.polypheny.db.algebra.logical.document.LogicalRelToDocumentMappingTransform;
import org.polypheny.db.algebra.logical.relational.LogicalRelMappingTransform;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.catalog.mapping.binding.DocumentMappingBinding;
import org.polypheny.db.catalog.mapping.binding.RelMappingBinding;
import org.polypheny.db.catalog.mapping.binding.RelToDocumentMappingBinding;


/**
 * Builds source scans from the query snapshot and attaches their mappings before combining them.
 * Targets with multiple sources combine their mapped results with UNION ALL.
 */
public final class MappingScanBuilder {

    private final Snapshot snapshot;
    private final Supplier<AlgBuilder> builderFactory;


    public MappingScanBuilder( Snapshot snapshot, Supplier<AlgBuilder> builderFactory ) {
        this.snapshot = snapshot;
        this.builderFactory = builderFactory;
    }


    public AlgNode build( AllocationEntity target ) {
        return switch ( target.dataModel ) {
            case RELATIONAL -> buildRelScan( target );
            case DOCUMENT -> buildDocumentScan( target );
            case GRAPH -> createPhysicalScan( AdapterManager.getInstance().getAdapter( target.adapterId ).orElseThrow(), target );
        };
    }


    private AlgNode buildRelScan( AllocationEntity target ) {
        var branches = mappedRelBranches( target );
        if ( branches.isEmpty() ) {
            var adapter = AdapterManager.getInstance().getAdapter( target.adapterId ).orElseThrow();
            return createPhysicalScan( adapter, target );
        }
        return branches.size() == 1 ? branches.get( 0 ) : combineRelScans( branches, target.getTupleType() );
    }


    private AlgNode buildDocumentScan( AllocationEntity target ) {
        var mappings = snapshot.mappings().getMappingsForLogicalEntity( target.logicalId );
        if ( mappings.isEmpty() ) {
            var adapter = AdapterManager.getInstance().getAdapter( target.adapterId )
                    .orElseThrow( () -> MappingError.Missing.adapter( target.adapterId ) );
            return createPhysicalScan( adapter, target );
        }
        if ( mappings.stream().anyMatch( mapping -> mapping.sourceModel() == DataModel.RELATIONAL ) ) {
            if ( mappings.size() != 1 ) {
                throw MappingError.Unsupported.editor( "Relational-to-document mappings require a separate target collection." );
            }
            var mapping = mappings.get( 0 );
            return buildRelToDocumentMappedScan( mapping, resolveAllocation( mapping, target, false ) );
        }
        List<AlgNode> branches = mappings.stream()
                .map( mapping -> buildDocumentMappedScan( mapping, resolveAllocation( mapping, target, mappings.size() == 1 ) ) )
                .toList();
        return branches.size() == 1 ? branches.get( 0 ) : LogicalDocumentUnion.create( branches, true );
    }


    private AlgNode buildDocumentMappedScan( SchemaMapping mapping, AllocationEntity source ) {
        var adapter = AdapterManager.getInstance().getAdapter( source.adapterId )
                .orElseThrow( () -> MappingError.Missing.adapter( source.adapterId ) );
        var binding = DocumentMappingBinding.create( mapping, source, adapter.getCatalog() );
        try {
            return LogicalDocumentMappingTransform.create(
                    createPhysicalScan( adapter, source ), mapping, binding );
        } catch ( RuntimeException e ) {
            if ( MappingException.findCause( e ).isPresent() ) {
                throw e;
            }
            throw MappingError.Operation.scanFailed( mapping.name(), source.adapterId, e );
        }
    }


    /**
     * Builds one branch per mapping attached to the target.
     */
    public List<LogicalRelMappingTransform> mappedRelBranches( AllocationEntity target ) {
        // A branch is one path in the query plan that reads a physical source and applies its mapping to produce rows in the logical targets schema.
        // Find all mappings for the target
        var mappings = snapshot.mappings().getMappingsForLogicalEntity( target.logicalId );
        // One mapping or non
        // When there are multiple mappings, build one branch per mapping
        List<LogicalRelMappingTransform> branches = new ArrayList<>();
        for ( SchemaMapping mapping : mappings ) {
            // Find source allocation
            AllocationEntity source = resolveAllocation( mapping, target, mappings.size() == 1 );
            branches.add( buildRelMappedScan( mapping, source, target ) );
        }
        return branches;
    }


    private AllocationEntity resolveAllocation( SchemaMapping mapping, AllocationEntity original, boolean allowFallback ) {
        if ( mapping.sourceAllocationId() == null ) {
            if ( allowFallback && mapping.sourceModel() == mapping.targetModel() ) {
                return original;
            }
            throw MappingError.Missing.sourceAllocation( mapping.id(), null );
        }
        return SchemaMappingManager.sourceAllocations( snapshot, mapping ).stream()
                .findFirst()
                .orElseThrow( () -> MappingError.Missing.sourceAllocation( mapping.id(), mapping.sourceAllocationId() ) );
    }


    public LogicalRelToDocumentMappingTransform buildRelToDocumentMappedScan( SchemaMapping mapping, AllocationEntity source ) {
        var adapter = AdapterManager.getInstance().getAdapter( source.adapterId )
                .orElseThrow( () -> MappingError.Missing.adapter( source.adapterId ) );
        var binding = RelToDocumentMappingBinding.create( mapping, source, adapter.getCatalog() );
        try {
            return LogicalRelToDocumentMappingTransform.create( createPhysicalScan( adapter, source ), mapping, binding );
        } catch ( RuntimeException e ) {
            if ( MappingException.findCause( e ).isPresent() ) {
                throw e;
            }
            throw MappingError.Operation.scanFailed( mapping.name(), source.adapterId, e );
        }
    }


    private LogicalRelMappingTransform buildRelMappedScan( SchemaMapping mapping, AllocationEntity source, AllocationEntity target ) {
        // Obtain source adapter physical scan
        var adapter = AdapterManager.getInstance().getAdapter( source.adapterId )
                .orElseThrow( () -> MappingError.Missing.adapter( source.adapterId ) );
        AlgNode input;
        try {
            input = createPhysicalScan( adapter, source );
        } catch ( RuntimeException e ) {
            if ( MappingException.findCause( e ).isPresent() ) {
                throw e;
            }
            throw MappingError.Operation.scanFailed( mapping.name(), source.adapterId, e );
        }
        // transform() attaches the mapping to the plan
        return LogicalRelMappingTransform.create( input, mapping,
                RelMappingBinding.create( mapping, source, adapter.getCatalog() ), target.getTupleType() );
    }


    private AlgNode createPhysicalScan( Adapter<?> adapter, AllocationEntity source ) {
        return switch ( source.dataModel ) {
            case RELATIONAL -> adapter.getRelScan( source.id, builderFactory.get() );
            case DOCUMENT -> adapter.getDocumentScan( source.id, builderFactory.get() );
            case GRAPH -> adapter.getGraphScan( source.id, builderFactory.get() );
        };
    }


    private AlgNode combineRelScans( List<LogicalRelMappingTransform> branches, AlgDataType targetType ) {
        AlgBuilder union = builderFactory.get();
        branches.forEach( union::push );
        // Append the branches using UNION ALL
        AlgNode alg = union.union( true, branches.size() ).build();
        // Set operations derive a common row type without column IDs. Restore the logical target identity.
        List<RexNode> fields = new ArrayList<>();
        for ( int i = 0; i < alg.getTupleType().getFieldCount(); i++ ) {
            fields.add( new RexIndexRef( i, alg.getTupleType().getFields().get( i ).getType() ) );
        }
        return LogicalRelProject.create( alg, fields, targetType );
    }

}
