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

package org.polypheny.db.webui.crud;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.mapping.expression.RelToDocumentMappingExpressionBuilder;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentMappingRulesValidator;
import org.polypheny.db.functions.mapping.RelToDocumentMappingRuntimeFunctions;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.exceptions.MappingExecutionException;
import org.polypheny.db.catalog.mapping.RelToDocumentMappingState;
import org.polypheny.db.ddl.RelToDocumentMappingUpdate.ColumnField;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.type.PolyTypeUtil;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.webui.models.mapping.MappingModel;

final class RelToDocumentConversionValidator {

    static final int SAMPLE_SIZE = 10;


    private RelToDocumentConversionValidator() {
    }


    static MappingModel.FieldCheck validate( RelToDocumentMappingState state, ColumnField column, Statement statement ) {
        var rule = new RelToDocumentConvertColumnMappingRule( column.sourceColumnId(), column.targetPath(), column.targetType(),
                column.precision(), column.scale(), column.defaultValue(), column.errorAsDefault() );
        var context = statement.getDataContext();
        var types = new HashMap<Long, AlgDataType>();
        state.sourceColumns().forEach( source -> types.put( source.id, source.getAlgDataType( context.getTypeFactory() ) ) );
        RelToDocumentMappingRulesValidator.validateSource( List.of( rule ), types, context.getTypeFactory() );
        var adapter = AdapterManager.getInstance().getAdapter( state.adapter().id )
                .orElseThrow( () -> MappingError.Missing.adapter( state.adapter().id ) );
        try {
            var builder = AlgBuilder.create( statement );
            var scan = adapter.getRelScan( state.sourceAllocation().id, builder );
            var source = RelToDocumentMappingExpressionBuilder.resolveSourceField( state.binding(), rule.sourceColumnId(), scan.getTupleType(), context.getTypeFactory() );
            var sample = builder.push( scan ).limit( 0, SAMPLE_SIZE ).build();
            var implementation = statement.getQueryProcessor().prepareQuery( AlgRoot.of( sample, Kind.SELECT ), true, false );
            try ( var iterator = implementation.execute( statement, SAMPLE_SIZE ) ) {
                return checkColumn( rule, source.getType(), source.getIndex(), iterator.getNextBatch( SAMPLE_SIZE ),
                        state.mapping().name(), state.binding().columns().get( rule.sourceColumnId() ).name, context );
            }
        } catch ( RuntimeException e ) {
            if ( MappingException.findCause( e ).isPresent() ) {
                throw e;
            }
            throw MappingError.Operation.scanFailed( state.mapping().name(), state.adapter().id, e );
        }
    }


    static MappingModel.FieldCheck checkColumn( RelToDocumentConvertColumnMappingRule rule, AlgDataType sourceType, int sourceIndex,
            List<List<PolyValue>> rows, String mappingName, String sourceName, DataContext context ) {
        var defaults = rule.defaultValue() == null ? PolyList.<PolyValue>of() : PolyList.of( rule.defaultValue() );
        var precision = PolyInteger.of( PolyTypeUtil.resolvePrecision( rule.targetType(), rule.precision() ) );
        var scale = PolyInteger.of( PolyTypeUtil.resolveScale( rule.targetType(), rule.scale() ) );
        var mapping = PolyString.of( mappingName );
        var source = PolyString.of( sourceName );
        var path = PolyString.of( String.join( ".", rule.targetPath() ) );
        List<MappingModel.ConversionFailure> errors = new ArrayList<>();
        int defaulted = 0;
        int count = Math.min( rows.size(), SAMPLE_SIZE );
        for ( int i = 0; i < count; i++ ) {
            var value = rows.get( i ).get( sourceIndex );
            try {
                RelToDocumentMappingRuntimeFunctions.convertColumn( value, sourceType.getPolyType(), rule.targetType(),
                        precision, scale, mapping, source, path, PolyList.of(), PolyBoolean.FALSE, context );
            } catch ( MappingExecutionException e ) {
                if ( !defaults.isEmpty() || rule.errorAsDefault() ) {
                    RelToDocumentMappingRuntimeFunctions.convertColumn( value, sourceType.getPolyType(), rule.targetType(),
                            precision, scale, mapping, source, path, defaults, PolyBoolean.of( rule.errorAsDefault() ), context );
                    defaulted++;
                } else {
                    errors.add( new MappingModel.ConversionFailure( i + 1,
                            new MappingModel.Error( e.getCode(), e.getMessage(), e.fieldErrors, e.blockingEntities ) ) );
                }
            }
        }
        return new MappingModel.FieldCheck( count, defaulted, errors );
    }

}
