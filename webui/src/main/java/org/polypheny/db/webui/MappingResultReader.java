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

package org.polypheny.db.webui;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.polypheny.db.ResultIterator;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.logical.relational.LogicalRelMappingTransform;
import org.polypheny.db.algebra.mapping.RelConvertColumnTransformer;
import org.polypheny.db.algebra.rules.MappingTransformRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.exceptions.MappingExecutionException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.webui.models.catalog.FieldDefinition;
import org.polypheny.db.webui.models.results.DocResult;
import org.polypheny.db.webui.models.results.DocResult.DocResultBuilder;

/**
 * Shared result reading for Show Data and unsaved mapping previews.
 */
public final class MappingResultReader {

    private MappingResultReader() {
    }


    private static ResultIterator execute( Statement statement, AlgNode plan, int batchSize ) {
        var implementation = statement.getQueryProcessor().prepareQuery( AlgRoot.of( plan, Kind.SELECT ), true, false );
        return implementation.execute( statement, batchSize );
    }


    public static RelationalReader readRelational( Statement statement, LogicalRelMappingTransform mapping, int batchSize ) {
        var projects = MappingTransformRule.REL_INSTANCE.projectFields( mapping );
        // Compile the physical scan alone. Each returned row is still in the input order of these expressions.
        return new RelationalReader( execute( statement, mapping.getInput(), batchSize ), projects, statement.getDataContext() );
    }


    public static List<List<PolyValue>> readRelational( ResultIterator iterator, int currentPage ) {
        return readPage( iterator, currentPage );
    }


    public static RelationalRow convertRelationalRow( List<PolyValue> row, List<RexNode> projects, DataContext context, long ordinal ) {
        List<PolyValue> values = new ArrayList<>( projects.size() );
        Map<Integer, String> errors = new HashMap<>();
        for ( var project : projects ) {
            if ( project instanceof RexIndexRef direct ) {
                values.add( row.get( direct.getIndex() ) );
            } else if ( project instanceof RexLiteral literal ) {
                values.add( literal.getValue( literal.getType() ) );
            } else if ( project instanceof RexCall call && call.getKind() == Kind.REL_MAPPING_CONVERT ) {
                var source = (RexIndexRef) call.getOperands().get( 0 );
                var name = ((RexLiteral) call.getOperands().get( 1 )).getValue().asString();
                var mappingName = ((RexLiteral) call.getOperands().get( 2 )).getValue().asString().value;
                var targetTableName = ((RexLiteral) call.getOperands().get( 3 )).getValue().asString().value;
                var defaultValue = ((RexLiteral) call.getOperands().get( 4 )).getValue().asList();
                var value = row.get( source.getIndex() );
                try {
                    values.add( RelConvertColumnTransformer.convert( value, name, mappingName, targetTableName, source.getType(), call.getType(), defaultValue, context ) );
                } catch ( MappingExecutionException e ) {
                    errors.put( values.size(), e.getMessage() );
                    values.add( null );
                }
            } else {
                throw MappingError.Unsupported.previewExpression( project.toString() );
            }
        }
        return new RelationalRow( values, errors, ordinal );
    }


    public static RelationalPage relationalPage( List<RelationalRow> selected, long rowCount ) {
        Map<Integer, Map<Integer, String>> errors = new HashMap<>();
        for ( int row = 0; row < selected.size(); row++ ) {
            if ( !selected.get( row ).errors().isEmpty() ) {
                errors.put( row, selected.get( row ).errors() );
            }
        }
        return new RelationalPage( selected.stream().map( RelationalRow::values ).toList(), errors, rowCount );
    }


    public static DocResultBuilder<?, ?> readDocument( Statement statement, AlgNode plan, int batchSize ) {
        return readDocument( execute( statement, plan, batchSize ), 1 );
    }


    public static DocResultBuilder<?, ?> readDocument( ResultIterator iterator, int currentPage ) {
        var data = readPage( iterator, currentPage );
        return DocResult.builder().dataModel( DataModel.DOCUMENT )
                .header( new FieldDefinition[]{ FieldDefinition.builder().name( "Document" ).dataType( DataModel.DOCUMENT.name() ).build() } )
                .data( data.stream().map( row -> row.get( 0 ).toJson() ).toArray( String[]::new ) )
                .affectedTuples( data.size() );
    }


    private static List<List<PolyValue>> readPage( ResultIterator iterator, int currentPage ) {
        List<List<PolyValue>> data = new ArrayList<>();
        try ( iterator ) {
            for ( int i = 0; i < currentPage; i++ ) {
                data = iterator.getNextBatch();
            }
        }
        return data;
    }


    public record RelationalReader( ResultIterator iterator, List<RexNode> projects, DataContext context ) implements AutoCloseable {

        public List<List<PolyValue>> readSourceRows() {
            return iterator.getNextBatch();
        }


        public List<List<PolyValue>> readSourceRows( int fetchSize ) {
            return iterator.getNextBatch( fetchSize );
        }


        public RelationalRow convert( List<PolyValue> row, long ordinal ) {
            return convertRelationalRow( row, projects, context, ordinal );
        }


        @Override
        public void close() {
            iterator.close();
        }
    }


    public record RelationalRow( List<PolyValue> values, Map<Integer, String> errors, long ordinal ) {
    }


    public record RelationalPage( List<List<PolyValue>> rows, Map<Integer, Map<Integer, String>> errors, long rowCount ) {
    }

}
