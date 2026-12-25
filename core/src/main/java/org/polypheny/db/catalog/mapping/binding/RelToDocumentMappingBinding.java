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

package org.polypheny.db.catalog.mapping.binding;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.catalogs.AdapterCatalog;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.util.Pair;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentMappingRulesValidator;

/**
 * Binds the physical relational input independently of the logical document target.
 */
public record RelToDocumentMappingBinding( long mappingId, long allocationId, long logicalEntityId,
                                           long adapterId, long physicalEntityId, Map<Long, PhysicalColumn> columns ) {

    public RelToDocumentMappingBinding {
        columns = Map.copyOf( columns );
    }


    public static RelToDocumentMappingBinding create( SchemaMapping mapping, AllocationEntity source, AdapterCatalog catalog ) {
        RelToDocumentMappingRulesValidator.validateMapping( mapping );
        if ( source.dataModel != DataModel.RELATIONAL || !Objects.equals( mapping.sourceAllocationId(), source.id ) ) {
            throw MappingError.Algebra.allocationMismatch( mapping.id(), source.id );
        }
        if ( catalog == null ) {
            throw MappingError.Missing.adapterCatalog( source.adapterId );
        }
        if ( !(catalog instanceof RelAdapterCatalog) ) {
            throw MappingError.Unsupported.relationalAdapterRequired( mapping.id(), source.id );
        }
        var physicals = catalog.getPhysicalsFromAllocs( source.id );
        if ( physicals == null || physicals.size() != 1 || !(physicals.get( 0 ) instanceof PhysicalTable table) ) {
            throw MappingError.Missing.physicalTable( mapping.id(), source.id );
        }
        if ( catalog.adapterId != source.adapterId || !source.equals( catalog.allocations.get( source.id ) )
                || table.allocationId != source.id || table.logicalId != source.logicalId || table.adapterId != source.adapterId ) {
            throw MappingError.Algebra.physicalBindingMismatch( mapping.id(), source.id );
        }
        Map<Long, PhysicalColumn> columns = new HashMap<>();
        for ( PhysicalColumn column : table.columns ) {
            var registered = catalog.fields.get( Pair.of( source.id, column.id ) );
            if ( !column.equals( registered ) || column.allocId != source.id || column.logicalEntityId != source.logicalId
                    || column.adapterId != source.adapterId || columns.putIfAbsent( column.id, column ) != null ) {
                throw MappingError.Algebra.physicalColumnMismatch( mapping.id(), column.id, source.id );
            }
        }
        var binding = new RelToDocumentMappingBinding( mapping.id(), source.id, source.logicalId, source.adapterId, table.id, columns );
        Map<Long, AlgDataType> types = new HashMap<>();
        columns.forEach( ( id, column ) -> types.put( id, column.getAlgDataType( AlgDataTypeFactory.DEFAULT ) ) );
        RelToDocumentMappingRulesValidator.validateSource( mapping.rules(), types, AlgDataTypeFactory.DEFAULT );
        return binding;
    }


}

