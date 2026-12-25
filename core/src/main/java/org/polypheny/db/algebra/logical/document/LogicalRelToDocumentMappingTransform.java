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

package org.polypheny.db.algebra.logical.document;

import java.util.List;
import java.util.Objects;
import lombok.Getter;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.core.document.DocumentAlg;
import org.polypheny.db.algebra.logical.common.LogicalMappingTransform;
import org.polypheny.db.catalog.mapping.binding.RelToDocumentMappingBinding;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentMappingRulesValidator;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.polyalg.arguments.StringArg;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.schema.trait.ModelTrait;

@Getter
public final class LogicalRelToDocumentMappingTransform extends LogicalMappingTransform implements DocumentAlg {

    private final RelToDocumentMappingBinding binding;


    private LogicalRelToDocumentMappingTransform( AlgNode input, AlgTraitSet traits, SchemaMapping mapping, RelToDocumentMappingBinding binding ) {
        super( input, traits.replace( Convention.NONE ).plus( ModelTrait.DOCUMENT ), mapping, DocumentType.ofId() );
        RelToDocumentMappingRulesValidator.validateMapping( mapping );
        if ( input.getModel() != DataModel.RELATIONAL || mapping.id() != binding.mappingId()
                || !Objects.equals( mapping.sourceAllocationId(), binding.allocationId() ) ) {
            throw MappingError.Algebra.allocationMismatch( mapping.id(), binding.allocationId() );
        }
        this.binding = binding;
    }


    public static LogicalRelToDocumentMappingTransform create( AlgNode input, SchemaMapping mapping, RelToDocumentMappingBinding binding ) {
        return new LogicalRelToDocumentMappingTransform( input, input.getCluster().traitSetOf( Convention.NONE ), mapping, binding );
    }


    public static LogicalRelToDocumentMappingTransform create( PolyAlgArgs args, List<AlgNode> inputs, AlgCluster cluster ) {
        if ( inputs.size() != 1 ) {
            throw MappingError.Algebra.inputCount( inputs.size() );
        }
        String value = args.getArg( "mappingId", StringArg.class ).getArg();
        long id;
        try {
            id = Long.parseLong( value );
        } catch ( NumberFormatException cause ) {
            throw MappingError.Validation.mappingId( value, cause );
        }
        var snapshot = cluster.getSnapshot();
        var mapping = snapshot.mappings().getMapping( id ).orElseThrow( () -> MappingError.Missing.mapping( id ) );
        var source = snapshot.alloc().getAllocations().stream().filter( allocation -> Objects.equals( mapping.sourceAllocationId(), allocation.id ) )
                .findFirst().orElseThrow( () -> MappingError.Missing.sourceAllocation( id, mapping.sourceAllocationId() ) );
        var catalog = Catalog.getInstance().getAdapterCatalog( source.adapterId ).orElseThrow( () -> MappingError.Missing.adapterCatalog( source.adapterId ) );
        return create( inputs.get( 0 ), mapping, RelToDocumentMappingBinding.create( mapping, source, catalog ) );
    }


    @Override
    public DocType getDocType() {
        return DocType.MAPPING;
    }


    @Override
    public AlgNode copy( AlgTraitSet traits, List<AlgNode> inputs ) {
        return new LogicalRelToDocumentMappingTransform( sole( inputs ), traits, getMapping(), binding );
    }


    @Override
    public PolyAlgArgs bindArguments() {
        return new PolyAlgArgs( getPolyAlgDeclaration() ).put( "mappingId", new StringArg( Long.toString( getMapping().id() ) ) );
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        return super.explainTerms( writer ).item( "binding", binding );
    }


    @Override
    public String algCompareString() {
        return getClass().getSimpleName() + "$" + getMapping() + "$" + binding + "$" + input.algCompareString();
    }

}

