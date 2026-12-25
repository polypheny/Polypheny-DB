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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.DeployMode;
import org.polypheny.db.algebra.logical.relational.LogicalRelMappingTransform;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelScan;
import org.polypheny.db.algebra.mapping.operator.RelMappingConvertOperator;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.rules.MappingTransformRule;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.catalog.entity.LogicalAdapter;
import org.polypheny.db.catalog.entity.LogicalAdapter.AdapterType;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.RelConstantColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.mapping.RelMappingState;
import org.polypheny.db.catalog.snapshot.LogicalRelSnapshot;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.ddl.RelMappingUpdate;
import org.polypheny.db.ddl.RelMappingUpdate.ColumnUpdate;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class MappingPreviewTest {

    private final LogicalColumn column = new LogicalColumn( 101, "amount", 50, 1, 1, PolyType.VARCHAR,
            null, 40, null, null, null, true, true, null, null );


    @BeforeAll
    static void initializeHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        if ( OperatorRegistry.get( OperatorName.REL_MAPPING_CONVERT ) == null ) {
            OperatorRegistry.register( OperatorName.REL_MAPPING_CONVERT, RelMappingConvertOperator.INSTANCE );
        }
    }


    private RelMappingUpdate update( ColumnUpdate requested ) {
        return new RelMappingUpdate( 7, -1, "original", "Draft", "totals", List.of( requested ), 1L, null, null,
                List.of( new RelMappingUpdate.ConstantColumn( null, "origin", PolyString.of( "CRM" ) ) ) );
    }


    @Test
    void errorOptionShowsPreviewErrorsAndPreservesQueryFailures() {
        var requested = new ColumnUpdate( column.id, "total", true, PolyType.INTEGER, false, null, null, "REL_CONVERT_COLUMN", null, true );
        var transform = plan( state(), update( requested ) );
        assertTrue( ((RelConvertColumnMappingRule) transform.getMapping().rules().get( 0 )).errorAsDefault() );
        var project = assertInstanceOf( LogicalRelProject.class, MappingTransformRule.REL_INSTANCE.apply( transform ) );
        var factory = new org.polypheny.db.prepare.JavaTypeFactoryImpl();
        var context = (org.polypheny.db.adapter.DataContext) java.lang.reflect.Proxy.newProxyInstance(
                org.polypheny.db.adapter.DataContext.class.getClassLoader(), new Class[]{ org.polypheny.db.adapter.DataContext.class },
                ( proxy, method, args ) -> method.getName().equals( "getTypeFactory" ) ? factory : null );
        var row = org.polypheny.db.webui.MappingResultReader.convertRelationalRow( List.of( PolyString.of( "bad" ) ), project.getProjects(), context, 1 );
        assertTrue( row.errors().get( 0 ).contains( "cannot convert value" ) );
        assertEquals( null, row.values().get( 0 ) );
        assertEquals( PolyType.INTEGER, project.getTupleType().getFields().get( 0 ).getType().getPolyType() );
        org.polypheny.db.algebra.mapping.DocProjectionTestSupport.ensureCodegenLanguages();
        var rex = project.getCluster().getRexBuilder();
        var expression = project.getProjects().get( 0 ).accept( new org.polypheny.db.rex.RexShuttle() {
            @Override
            public org.polypheny.db.rex.RexNode visitIndexRef( org.polypheny.db.rex.RexIndexRef ref ) {
                return rex.makeLiteral( "bad" );
            }
        } );
        var executable = new org.polypheny.db.rex.RexExecutorImpl( context ).getExecutable( rex, List.of( expression ), factory.builder().build() );
        assertThrows( org.polypheny.db.catalog.exceptions.MappingExecutionException.class, () -> executable.getFunction().apply( context ) );
    }


    @Test
    void previewsDefaultsForConvertAndCopyNullabilityChanges() {
        for ( String rule : List.of( "REL_CONVERT_COLUMN", "REL_COPY_COLUMN" ) ) {
            var requested = new ColumnUpdate( column.id, "total", true, rule.equals( "REL_CONVERT_COLUMN" ) ? PolyType.INTEGER : null,
                    false, null, null, rule, rule.equals( "REL_CONVERT_COLUMN" ) ? org.polypheny.db.type.entity.numerical.PolyInteger.of( 0 ) : PolyString.of( "unknown" ), false );
            var transform = plan( state(), update( requested ) );
            var project = assertInstanceOf( LogicalRelProject.class, MappingTransformRule.REL_INSTANCE.apply( transform ) );
            var context = (org.polypheny.db.adapter.DataContext) java.lang.reflect.Proxy.newProxyInstance(
                    org.polypheny.db.adapter.DataContext.class.getClassLoader(), new Class[]{ org.polypheny.db.adapter.DataContext.class },
                    ( proxy, method, args ) -> method.getName().equals( "getTypeFactory" ) ? new org.polypheny.db.prepare.JavaTypeFactoryImpl() : null );
            var row = org.polypheny.db.webui.MappingResultReader.convertRelationalRow( java.util.Collections.singletonList( null ), project.getProjects(), context, 1 );
            assertEquals( requested.defaultValue(), row.values().get( 0 ) );
            assertTrue( row.errors().isEmpty() );
        }
    }


    @Test
    void buildsDraftConversionExpressionsUsingTheExistingCatalogTableName() {
        var state = state();
        var update = update( new ColumnUpdate( column.id, "total", true, PolyType.INTEGER, false, null, null, "REL_CONVERT_COLUMN", null, false ) );
        var transform = plan( state, update );
        assertEquals( -1, transform.getMapping().id() );
        assertInstanceOf( RelConvertColumnMappingRule.class, transform.getMapping().rules().get( 0 ) );
        assertInstanceOf( RelConstantColumnMappingRule.class, transform.getMapping().rules().get( 1 ) );
        assertEquals( List.of( "total", "origin" ), transform.getTupleType().getFieldNames() );
        assertEquals( PolyType.INTEGER, transform.getTupleType().getFields().get( 0 ).getType().getPolyType() );
        var project = assertInstanceOf( LogicalRelProject.class, MappingTransformRule.REL_INSTANCE.apply( transform ) );
        var conversion = assertInstanceOf( RexCall.class, project.getProjects().get( 0 ) );
        assertEquals( OperatorName.REL_MAPPING_CONVERT, conversion.getOperator().getOperatorName() );
        assertEquals( "public.amounts", ((RexLiteral) conversion.operands.get( 3 )).getValue().asString().value );
        assertEquals( "CRM", ((RexLiteral) project.getProjects().get( 1 )).getValue().asString().value );
        assertEquals( "amount", state.physicalTables().get( 0 ).columns.get( 0 ).logicalName );
        var copied = (LogicalRelMappingTransform) transform.copy( transform.getTraitSet(), transform.getInputs() );
        assertEquals( project.getProjects(), ((LogicalRelProject) MappingTransformRule.REL_INSTANCE.apply( copied )).getProjects() );
    }


    @Test
    void executesCopyRulesWithRenamedFieldsWithoutChangingTheSourceBinding() {
        var state = state();
        var transform = plan( state, update( new ColumnUpdate( column.id, "renamed_amount", true, null, null, null, null, "REL_COPY_COLUMN", null, false ) ) );
        assertInstanceOf( RelCopyColumnMappingRule.class, transform.getMapping().rules().get( 0 ) );
        assertEquals( "renamed_amount", transform.getBinding().columns().get( column.id ).logicalName );
        assertEquals( "amount", state.physicalTables().get( 0 ).columns.get( 0 ).logicalName );
        assertEquals( List.of( "renamed_amount", "origin" ), MappingTransformRule.REL_INSTANCE.apply( transform ).getTupleType().getFieldNames() );
    }


    @Test
    void supportsConstantsOnlyMappingsWithUniqueTransientIdsAndNullValues() {
        var state = state();
        var update = new RelMappingUpdate( 7, -1, "original", "Draft", "totals", List.of( new ColumnUpdate( column.id, column.name, false ) ),
                1L, null, null, List.of( new RelMappingUpdate.ConstantColumn( null, "origin", PolyString.of( "CRM" ) ),
                new RelMappingUpdate.ConstantColumn( null, "empty", PolyNull.NULL ) ) );
        var transform = plan( state, update );
        assertEquals( 2, transform.getTupleType().getFieldIds().stream().distinct().count() );
        assertTrue( transform.getMapping().rules().stream().allMatch( RelConstantColumnMappingRule.class::isInstance ) );
        var project = assertInstanceOf( LogicalRelProject.class, MappingTransformRule.REL_INSTANCE.apply( transform ) );
        assertSame( transform.getInput(), project.getInput() );
        assertTrue( ((RexLiteral) project.getProjects().get( 1 )).isNull() );
    }


    private LogicalRelMappingTransform plan( RelMappingState state, RelMappingUpdate update ) {
        var planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        var rel = (LogicalRelSnapshot) Proxy.newProxyInstance( LogicalRelSnapshot.class.getClassLoader(), new Class[]{ LogicalRelSnapshot.class },
                ( proxy, method, args ) -> {
                    if ( method.getName().equals( "getTable" ) && args.length == 1 && args[0].equals( state.table().id ) ) {
                        return Optional.of( state.table() );
                    }
                    throw new UnsupportedOperationException( method.getName() );
                } );
        var snapshot = (Snapshot) Proxy.newProxyInstance( Snapshot.class.getClassLoader(), new Class[]{ Snapshot.class },
                ( proxy, method, args ) -> switch ( method.getName() ) {
                    case "rel" -> rel;
                    case "getNamespace" -> Optional.of( state.namespace() );
                    default -> throw new UnsupportedOperationException( method.getName() );
                } );
        var cluster = AlgCluster.create( planner, new RexBuilder( AlgDataTypeFactory.DEFAULT ), null, snapshot );
        var physical = state.physicalTables().get( 0 );
        return MappingPreview.relationalPlan( state, update, physical, LogicalRelScan.create( cluster, physical ),
                MappingPreview.relationalColumns( state, update ) );
    }


    private RelMappingState state() {
        var physical = new PhysicalColumn( "source_amount", 50, 60, 7, 0, column );
        return new RelMappingState( new LogicalAdapter( 7, "csv_source", "CSV", AdapterType.SOURCE, DeployMode.EMBEDDED, Map.of() ),
                new SchemaMapping( -1, "Import", MappingKind.PHYSICAL_TO_LOGICAL, null, 50, DataModel.RELATIONAL, DataModel.RELATIONAL,
                        List.of( new RelCopyColumnMappingRule( column.id, null, false ) ), 60L, Map.of(), true ),
                new LogicalNamespace( 1, "public", DataModel.RELATIONAL, false, false ),
                new LogicalTable( 50, "amounts", 1, EntityType.SOURCE, null, false ), List.of( column ),
                List.of( new PhysicalTable( 70, 60, 50, "amounts.csv", List.of( physical ), 1, "files", List.of(), 7 ) ), "original", null, null );
    }

}
