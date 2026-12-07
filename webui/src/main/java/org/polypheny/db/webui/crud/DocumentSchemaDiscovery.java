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

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.algebra.AlgCollations;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.logical.document.LogicalDocumentSort;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.mapping.DocumentMappingState;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.webui.models.mapping.MappingModel;

/**
 * Discovers field paths and their observed types by sampling source documents,
 * with limits on sample size, nesting depth, distinct paths, and inspected values.
 */
final class DocumentSchemaDiscovery {

    static final int MAX_DOCUMENTS = 1000;
    static final int MAX_DEPTH = 32;
    static final int MAX_PATHS = 1000;
    static final int MAX_VISITED_VALUES = 10000;


    private DocumentSchemaDiscovery() {
    }


    static void validateSampleSize( int sampleSize ) {
        if ( sampleSize < 1 || sampleSize > MAX_DOCUMENTS ) {
            throw MappingError.Validation.fields( Map.of( "sampleSize", "Sample between 1 and " + MAX_DOCUMENTS + " documents." ) );
        }
    }


    /**
     * Samples source documents and infers their field structure
     */
    static MappingModel.DocumentSchema discover( DocumentMappingState state, int sampleSize, Statement statement ) {

        // Validates the requested sample size
        validateSampleSize( sampleSize );

        // Find selected physical source and its adapter
        var physical = state.physical();
        var adapter = AdapterManager.getInstance().getAdapter( physical.adapterId )
                .orElseThrow( () -> MappingError.Missing.adapter( physical.adapterId ) );

        try {
            // Build a document scan with a limit matching the sample size
            var builder = AlgBuilder.create( statement );
            var scan = adapter.getDocumentScan( physical.allocationId, builder );
            var sample = LogicalDocumentSort.create( scan, AlgCollations.EMPTY, List.of(), null,
                    scan.getCluster().getRexBuilder().makeExactLiteral( BigDecimal.valueOf( sampleSize ) ) );
            // Prepare and executes query
            var implementation = statement.getQueryProcessor().prepareQuery( AlgRoot.of( sample, Kind.SELECT ), true, false );
            try ( var iterator = implementation.execute( statement, sampleSize ) ) {
                return buildSchema( iterator.getNextBatch( sampleSize ), sampleSize, MAX_DEPTH, MAX_PATHS, MAX_VISITED_VALUES );
            }
        } catch ( RuntimeException e ) {
            if ( MappingException.findCause( e ).isPresent() ) {
                throw e;
            }
            throw MappingError.Operation.scanFailed( state.mapping().name(), physical.adapterId, e );
        }
    }


    /**
     * Builds a schema description from the sampled rows
     * Converts paths into the final schema
     */
    static MappingModel.DocumentSchema buildSchema( List<List<PolyValue>> rows, int sampleSize, int maxDepth, int maxPaths, int maxVisitedValues ) {
        validateSampleSize( sampleSize );
        // Creates a DocumentSchemaBuilder with limits for nesting depth, distinct paths, and inspected values
        var documentSchemaBuilder = new DocumentSchemaBuilder( maxDepth, maxPaths, maxVisitedValues );
        int count = Math.min( sampleSize, rows.size() );
        for ( int i = 0; i < count && !documentSchemaBuilder.analysisLimitReached; i++ ) {
            var row = rows.get( i );
            // Each row first value is expected to contain the document
            // empty rows and null or non-document values are skipped
            if ( !row.isEmpty() && !ScalarConversions.isNull( row.get( 0 ) ) && row.get( 0 ).isDocument() ) {
                // walk each document recursively and build path
                documentSchemaBuilder.inspectChildren( row.get( 0 ), List.of() );
            }
        }
        // Combine the observations into a list of field paths and their types
        // documentSchemaBuilder stores observations as Map<List<String>, Set<String>> paths
        var fields = documentSchemaBuilder.paths.entrySet().stream()
                .map( entry -> new MappingModel.DocumentSchemaField( entry.getKey(), List.copyOf( entry.getValue() ) ) ).toList();
        return new MappingModel.DocumentSchema( fields, count, documentSchemaBuilder.truncated );
    }


    /**
     * Builds schema
     */
    private static final class DocumentSchemaBuilder {

        private final int maxDepth;
        private final int maxPaths;
        private final int maxVisitedValues;
        private final Map<List<String>, Set<String>> paths = new LinkedHashMap<>();
        private int visited;
        private boolean truncated; // nesting-depth limit reached; analyzer can still inspect other branches
        private boolean analysisLimitReached; // analyzer has reached a limit that requires it to stop processing further fields and documents


        private DocumentSchemaBuilder( int maxDepth, int maxPaths, int maxVisitedValues ) {
            this.maxDepth = maxDepth;
            this.maxPaths = maxPaths;
            this.maxVisitedValues = maxVisitedValues;
        }


        /**
         * builds child paths
         * For an object field appends the field name to the parent path.
         * For an array element appends "*", representing []
         * @param value object field
         * @param parent parent path
         */
        private void inspectChildren( PolyValue value, List<String> parent ) {
            if ( !ScalarConversions.isNull( value ) && value.isDocument() ) {
                // value is a non-null document object
                for ( var entry : value.asDocument().entrySet() ) {
                    var path = new ArrayList<>( parent );
                    path.add( entry.getKey().value );
                    inspectValue( entry.getValue(), List.copyOf( path ) );
                    if ( analysisLimitReached ) {
                        return;
                    }
                }
            } else if ( !ScalarConversions.isNull( value ) && value.isList() ) {
                // list
                var path = new ArrayList<>( parent );
                path.add( "*" );
                var key = List.copyOf( path );
                for ( PolyValue element : value.asList() ) {
                    inspectValue( element, key );
                    if ( analysisLimitReached ) {
                        return;
                    }
                }
            }
        }


        /**
         * Records one inspected value and its type in path
         */
        private void inspectValue( PolyValue value, List<String> path ) {
            if ( analysisLimitReached || ++visited > maxVisitedValues || !paths.containsKey( path ) && paths.size() >= maxPaths ) {
                truncated = true;
                analysisLimitReached = true;
                return;
            }
            // record "DOCUMENT" for PolyType.DOCUMENT and "ARRAY" for PolyType.ARRAY
            paths.computeIfAbsent( path, ignored -> new TreeSet<>() ).add( ScalarConversions.isNull( value ) ? "NULL" : value.type.name() );
            if ( !ScalarConversions.isNull( value ) && (value.isDocument() && !value.asDocument().isEmpty() || value.isList() && !value.asList().isEmpty()) ) {
                if ( path.size() >= maxDepth ) {
                    truncated = true;
                } else {
                    inspectChildren( value, path );
                }
            }
        }
    }
}
