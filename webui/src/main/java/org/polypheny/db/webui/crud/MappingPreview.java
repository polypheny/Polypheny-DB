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
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.algebra.AlgCollations;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.logical.document.LogicalDocumentMappingTransform;
import org.polypheny.db.algebra.logical.document.LogicalDocumentSort;
import org.polypheny.db.algebra.logical.document.LogicalRelToDocumentMappingTransform;
import org.polypheny.db.algebra.logical.relational.LogicalRelMappingTransform;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.catalog.mapping.binding.DocumentMappingBinding;
import org.polypheny.db.algebra.mapping.scan.MappingScanBuilder;
import org.polypheny.db.catalog.mapping.binding.RelMappingBinding;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConstantColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.mapping.DocumentMappingState;
import org.polypheny.db.catalog.mapping.RelMappingState;
import org.polypheny.db.catalog.mapping.RelToDocumentMappingState;
import org.polypheny.db.ddl.DocumentMappingUpdate;
import org.polypheny.db.ddl.RelMappingUpdate;
import org.polypheny.db.ddl.RelToDocumentMappingUpdate;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.webui.MappingResultReader;
import org.polypheny.db.webui.MappingResultReader.RelationalRow;
import org.polypheny.db.webui.models.catalog.UiColumnDefinition;
import org.polypheny.db.webui.models.results.DocResult;
import org.polypheny.db.webui.models.results.RelationalResult;

/**
 * Produces preview results from an unsaved mapping definition.
 * Previews build temporary mappings and use the shared Show Data readers.
 * The workflow:
 * 1. Builds a physical source scan with the sample limit.
 * 2. Creates a temporary SchemaMapping.
 * 3. Attaches the mapping transform for the source and target models.
 * 4. Uses the same model-specific result readers as Show Data.
 * 5. Reads results, preserving per-cell relational errors and configured document error/default behavior.
 */
final class MappingPreview {

    static final int SAMPLE_SIZE = 100;


    private MappingPreview() {
    }


    /**
     * Relational Preview
     * Builds the proposed target columns, including their names, types, order, and constants.
     * Reads up to 100 rows directly from the mapping physical sources.
     */
    static RelationalResult relational( RelMappingState state, RelMappingUpdate update, Statement statement ) {
        var namespace = statement.getTransaction().getSnapshot().getNamespace( update.targetNamespaceId() )
                .orElseThrow( MappingError.Missing::targetNamespace );
        var targets = relationalColumns( state, update );
        var header = targets.stream().map( MappingPreview::header ).toList();
        List<RelationalRow> output = new ArrayList<>();
        for ( var physical : state.physicalTables() ) {
            int remaining = SAMPLE_SIZE - output.size();
            if ( remaining == 0 ) {
                break;
            }
            var adapter = AdapterManager.getInstance().getAdapter( physical.adapterId )
                    .orElseThrow( () -> MappingError.Missing.adapter( physical.adapterId ) );
            var builder = AlgBuilder.create( statement );
            // Read the physical source directly, never the target or its other mappings.
            var scan = adapter.getRelScan( physical.allocationId, builder );
            var sourceSample = builder.push( scan ).limit( 0, remaining ).build();
            var transform = relationalPlan( state, update, physical, sourceSample, targets );
            try ( var reader = MappingResultReader.readRelational( statement, transform, remaining ) ) {
                for ( var row : reader.readSourceRows( remaining ) ) {
                    output.add( reader.convert( row, output.size() ) );
                }
            }
        }
        var page = MappingResultReader.relationalPage( output, output.size() );
        return RelationalResult.builder().dataModel( DataModel.RELATIONAL )
                .namespace( namespace.name ).table( update.logicalTableName() ).header( header.toArray( UiColumnDefinition[]::new ) )
                .data( LanguageCrud.computeResultData( page.rows(), header, statement.getTransaction() ).toArray( String[][]::new ) )
                .cellErrors( page.errors() )
                .currentPage( 1 ).highestPage( 1 ).hasMore( false ).affectedTuples( output.size() ).build();
    }


    /**
     * Preserves column order, including existing shared targets.
     */
    private static int targetPosition( RelMappingState state, LogicalColumn column ) {
        return state.fixedTargetEntityId() == null ? column.position : state.targetColumns().stream()
                .filter( target -> state.namespace().caseSensitive ? target.name.equals( column.name ) : target.name.equalsIgnoreCase( column.name ) )
                .mapToInt( target -> target.position ).findFirst().orElse( column.position );
    }


    static List<LogicalColumn> relationalColumns( RelMappingState state, RelMappingUpdate update ) {
        var targets = new ArrayList<>( update.columns().stream().filter( column -> !Boolean.FALSE.equals( column.included() ) )
                .<LogicalColumn>map( column -> state.previewColumn( column ).toBuilder().name( column.logicalName() ).build() )
                .sorted( Comparator.comparingInt( column -> targetPosition( state, column ) ) ).toList() );
        for ( int i = 0; i < update.constants().size(); i++ ) {
            var constant = update.constants().get( i );
            // New constants need field identities, but never allocate catalog IDs during preview.
            long id = constant.logicalColumnId() == null ? -1L - i : constant.logicalColumnId();
            targets.add( new LogicalColumn( id, constant.logicalName(), state.table().id, update.targetNamespaceId(), targets.size() + 1,
                    constant.type(), null, constant.precision(), constant.scale(), null, null, true, true, null, null ) );
        }
        return List.copyOf( targets );
    }


    static LogicalRelMappingTransform relationalPlan( RelMappingState state, RelMappingUpdate update, PhysicalTable physical,
            AlgNode source, List<LogicalColumn> targets ) {
        var targetColumns = targets.stream().collect( Collectors.toMap( column -> column.id, column -> column ) );
        var mapping = new SchemaMapping( -1, update.mappingName(), state.mapping().kind(), null, physical.logicalId,
                state.mapping().sourceModel(), state.mapping().targetModel(), state.mapping().rules(),
                physical.allocationId, state.mapping().excludedColumnRules(), true );
        // apply unsaved changes to temporary mapping definition
        mapping = SchemaMappingManager.updateColumnRules( mapping, update.columns(), targetColumns, state.physicalTables() );
        var rules = new ArrayList<MappingRule>( mapping.rules().stream().filter( rule -> !(rule instanceof RelConstantColumnMappingRule) ).toList() );
        int firstConstant = targets.size() - update.constants().size();
        for ( int i = 0; i < update.constants().size(); i++ ) {
            rules.add( new RelConstantColumnMappingRule( targets.get( firstConstant + i ).id, update.constants().get( i ).value() ) );
        }
        mapping = new SchemaMapping( mapping.id(), mapping.name(), mapping.kind(), null, mapping.targetEntityId(),
                mapping.sourceModel(), mapping.targetModel(), rules, mapping.sourceAllocationId(), mapping.excludedColumnRules(), true );

        // Alias the input using draft names without changing the registered physical metadata.
        var factory = source.getCluster().getTypeFactory();
        var fields = source.getTupleType().getFields().stream().filter( field -> targetColumns.containsKey( field.getId() ) ).toList();
        var sourceType = factory.builder();
        fields.forEach( field -> sourceType.add( field.getId(), targetColumns.get( field.getId() ).name, field.getPhysicalName(), field.getType() ) );
        var input = fields.isEmpty() ? source : LogicalRelProject.create( source,
                fields.stream().map( field -> source.getCluster().getRexBuilder().makeInputRef( field.getType(), field.getIndex() ) ).toList(), sourceType.build() );
        var physicalColumns = physical.columns.stream().collect( Collectors.toMap( column -> column.id,
                column -> targetColumns.containsKey( column.id ) ? column.toBuilder().logicalName( targetColumns.get( column.id ).name ).build() : column ) );
        var binding = new RelMappingBinding( physical.allocationId, physical.logicalId, physical.adapterId, physical.id, physicalColumns );
        var targetType = factory.builder();
        targets.forEach( column -> targetType.add( column.id, column.name, null, column.getAlgDataType( factory ) ) );
        return LogicalRelMappingTransform.create( input, mapping, binding, targetType.build() );
    }


    /**
     * Builds column metadata for the viewer.
     */
    private static UiColumnDefinition header( LogicalColumn column ) {
        return UiColumnDefinition.builder().id( column.id ).name( column.name ).dataType( column.type.name() )
                .collectionsType( column.collectionsType == null ? null : column.collectionsType.name() )
                .nullable( column.nullable ).precision( column.length ).scale( column.scale )
                .dimension( column.dimension ).cardinality( column.cardinality ).build();
    }

    /**
     * Document Preview
     * Builds a temporary SchemaMapping containing the submitted document rules and binds it to the selected physical source.
     */
    static DocResult document( DocumentMappingState state, DocumentMappingUpdate update, Statement statement ) {
        var namespace = statement.getTransaction().getSnapshot().getNamespace( update.targetNamespaceId() )
                .orElseThrow( MappingError.Missing::targetNamespace );
        var physical = state.physical();
        var adapter = AdapterManager.getInstance().getAdapter( physical.adapterId )
                .orElseThrow( () -> MappingError.Missing.adapter( physical.adapterId ) );
        var scan = adapter.getDocumentScan( physical.allocationId, AlgBuilder.create( statement ) );
        // The transient mapping binds to the source allocation, including when creating against an existing target.
        var mapping = new SchemaMapping( -1, update.mappingName(), state.mapping().kind(), null, physical.logicalId,
                state.mapping().sourceModel(), state.mapping().targetModel(), update.documentRules().toMappingRules(),
                physical.allocationId, Map.of(), update.documentRules().includeEmptyDocuments() );
        var binding = new DocumentMappingBinding( physical.allocationId, physical.logicalId, physical.adapterId, physical.id );
        var limit = scan.getCluster().getRexBuilder().makeExactLiteral( BigDecimal.valueOf( SAMPLE_SIZE ) );
        var sourceSample = LogicalDocumentSort.create( scan, AlgCollations.EMPTY, List.of(), null, limit );
        var transform = LogicalDocumentMappingTransform.create( sourceSample, mapping, binding );
        // Unwind may expand one input document into many output documents.
        var resultSample = LogicalDocumentSort.create( transform, AlgCollations.EMPTY, List.of(), null, limit );
        return MappingResultReader.readDocument( statement, resultSample, SAMPLE_SIZE ).namespace( namespace.name )
                .currentPage( 1 ).highestPage( 1 ).hasMore( false ).build();
    }


    static DocResult relToDocument( RelToDocumentMappingState state, RelToDocumentMappingUpdate update, Statement statement ) {
        update = state.validate( update, statement.getTransaction().getSnapshot() );
        var namespace = statement.getTransaction().getSnapshot().getNamespace( update.targetNamespaceId() )
                .orElseThrow( MappingError.Missing::targetNamespace );
        var plan = relToDocumentPlan( state, update, statement );
        return MappingResultReader.readDocument( statement, plan, SAMPLE_SIZE ).namespace( namespace.name )
                .currentPage( 1 ).highestPage( 1 ).hasMore( false ).build();
    }


    private static LogicalRelToDocumentMappingTransform relToDocumentPlan( RelToDocumentMappingState state, RelToDocumentMappingUpdate update, Statement statement ) {
        var mapping = new SchemaMapping( -1, update.mappingName(), state.mapping().kind(), null, -1,
                DataModel.RELATIONAL, DataModel.DOCUMENT, update.toMappingRules(), state.sourceAllocation().id, Map.of(), true );
        var scanBuilder = new MappingScanBuilder( statement.getTransaction().getSnapshot(), () -> AlgBuilder.create( statement ) );
        var transform = scanBuilder.buildRelToDocumentMappedScan( mapping, state.sourceAllocation() );
        var sample = AlgBuilder.create( statement ).push( transform.getInput() ).limit( 0, SAMPLE_SIZE ).build();
        return (LogicalRelToDocumentMappingTransform) transform.copy( transform.getTraitSet(), List.of( sample ) );
    }

}
