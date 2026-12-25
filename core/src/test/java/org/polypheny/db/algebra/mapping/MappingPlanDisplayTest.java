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

package org.polypheny.db.algebra.mapping;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableList;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.enumerable.EnumerableCalc;
import org.polypheny.db.algebra.enumerable.EnumerableRelToRelMapping;
import org.polypheny.db.algebra.enumerable.EnumerableDocumentToDocumentMapping;
import org.polypheny.db.algebra.enumerable.EnumerableMapping;
import org.polypheny.db.algebra.enumerable.EnumerableMappingRule;
import org.polypheny.db.algebra.enumerable.EnumerableRelToDocumentMapping;
import org.polypheny.db.algebra.enumerable.EnumerableValues;
import org.polypheny.db.algebra.polyalg.arguments.ListArg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.polyalg.arguments.RexArg;
import org.polypheny.db.algebra.polyalg.PolyAlgMetadata.GlobalStats;
import org.polypheny.db.algebra.rules.MappingTransformRule;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.plan.hep.HepPlanner;
import org.polypheny.db.plan.hep.HepProgramBuilder;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexExecutorImpl;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexProgram;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.algebra.mapping.operator.RelMappingConvertOperator;

class MappingPlanDisplayTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static JavaTypeFactoryImpl FACTORY;
    private static RexBuilder REX;


    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        DocProjectionTestSupport.ensureCodegenLanguages();
        FACTORY = new JavaTypeFactoryImpl();
        REX = new RexBuilder( FACTORY );
    }


    @Test
    void relationalMappingShowsPhysicalSourcesLogicalTargetsAndConstantsAfterReconstruction() {
        var text = FACTORY.createPolyType( PolyType.VARCHAR, 40 );
        var integer = FACTORY.createPolyType( PolyType.INTEGER );
        var inputType = FACTORY.builder().add( 10L, "amount1", "csv_amount", text ).add( 11L, "name1", "csv_name", text ).build();
        var outputType = FACTORY.builder().add( 11L, "customerName", null, text ).add( 10L, "total", null, integer )
                .add( 12L, "origin", null, text ).build();
        var defaultsType = FACTORY.createArrayType( FACTORY.createPolyType( PolyType.ANY ), -1 );
        var conversion = REX.makeCall( integer, RelMappingConvertOperator.INSTANCE, REX.makeInputRef( text, 0 ), REX.makeLiteral( "total" ),
                REX.makeLiteral( "Customers" ), REX.makeLiteral( "public.customers" ), REX.makeArray( defaultsType, List.of() ) );
        var calc = calc( inputType, List.of( REX.makeInputRef( text, 1 ), conversion, REX.makeLiteral( PolyString.of( "CRM" ), text ) ), outputType );
        var mapping = EnumerableRelToRelMapping.create( reconstructionArgs( calc ), List.of( calc.getInput() ), calc.getCluster() );
        var planner = new HepPlanner( new HepProgramBuilder().addRuleInstance( EnumerableMappingRule.INSTANCE ).build() );
        planner.setRoot( calc );
        assertInstanceOf( EnumerableRelToRelMapping.class, planner.findBestExp() );
        var expected = List.of( "csv_name > customerName", "csv_amount (VARCHAR(40)) > total (INTEGER)", "Constant > origin" );
        assertLabels( mapping, expected );
        assertLabels( mapping.copy( mapping.getTraitSet(), mapping.getInput(), mapping.getProgram() ), expected );
        var restored = EnumerableRelToRelMapping.create( reconstructionArgs( mapping ), List.of( mapping.getInput() ), mapping.getCluster() );
        assertLabels( restored, expected );
        var metadata = mapping.serializePolyAlgebra( MAPPER, GlobalStats.computeGlobalStats( mapping ) ).path( "metadata" );
        metadata.path( "badges" ).forEach( badge -> assertFalse( badge.path( "forKey" ).asText().equals( "conversion" ) ) );
        assertTrue( metadata.path( "table" ).toString().contains( "Mapping conversion CPU" ) );
        var expressions = restored.getProgram().getProjectList().stream().map( restored.getProgram()::expandLocalRef ).toList();
        var executable = new RexExecutorImpl( null ).getExecutable( REX, expressions, inputType );
        var context = (DataContext) Proxy.newProxyInstance( DataContext.class.getClassLoader(), new Class[]{ DataContext.class },
                ( proxy, method, args ) -> switch ( method.getName() ) {
                    case "getTypeFactory" -> FACTORY;
                    case "get" -> new PolyValue[]{ PolyString.of( "42" ), PolyString.of( "Ada" ) };
                    default -> null;
                } );
        assertEquals( List.of( PolyString.of( "Ada" ), PolyInteger.of( 42 ), PolyString.of( "CRM" ) ), List.of( executable.getFunction().apply( context ) ) );
    }


    @Test
    void relationalMappingNodeRetainsLabelsWhenOnlyCopiesRemain() {
        var text = FACTORY.createPolyType( PolyType.VARCHAR, 40 );
        var inputType = FACTORY.builder().add( 10L, "name1", "csv_name", text ).build();
        var outputType = FACTORY.builder().add( 10L, "name", null, text ).build();
        var calc = calc( inputType, List.of( REX.makeInputRef( text, 0 ) ), outputType );
        var mapping = EnumerableRelToRelMapping.create( reconstructionArgs( calc ), List.of( calc.getInput() ), calc.getCluster() );
        assertLabels( mapping, List.of( "csv_name > name" ) );
        assertTrue( calc.serializePolyAlgebra( MAPPER, null ).at( "/arguments/exprs/value/displayValues" ).isMissingNode() );
    }


    @Test
    void documentMappingShowsPathsPassThroughExclusionsAndConstants() {
        var calc = documentCalc( List.of( new DocumentCopyEntireMappingRule(),
                new DocumentCopyFieldMappingRule( List.of( "name" ), List.of( "customer", "name" ), null ),
                new DocumentConvertFieldMappingRule( List.of( "amount" ), List.of( "payment", "total" ), PolyType.INTEGER, null, null, null, false ),
                new DocumentConstantMappingRule( List.of( "origin" ), PolyString.of( "CRM" ) ),
                new DocumentExcludeFieldMappingRule( List.of( "secret" ) ) ) );
        var expected = List.of( "* > *", "secret > Excluded", "Constant > origin", "name > customer.name", "amount (ANY) > payment.total (INTEGER)" );
        assertLabels( calc, expected );
        var restored = EnumerableDocumentToDocumentMapping.create( reconstructionArgs( calc ), List.of( calc.getInput() ), calc.getCluster() );
        assertLabels( restored, expected );
        var source = PolyValue.fromJson( "{\"name\":\"Ada\",\"amount\":\"42\",\"secret\":true}" ).asDocument();
        var expression = restored.getProgram().expandLocalRef( restored.getProgram().getProjectList().get( 0 ) );
        assertEquals( PolyValue.fromJson( "{\"name\":\"Ada\",\"amount\":\"42\",\"origin\":\"CRM\",\"customer\":{\"name\":\"Ada\"},\"payment\":{\"total\":42}}" ),
                DocProjectionTestSupport.compile( expression ).transform( source, null ) );
        assertTrue( source.containsKey( PolyString.of( "secret" ) ) );
    }


    @Test
    void copyOnlyDocumentMappingsUseTheSameLabelsIncludingArrayPaths() {
        var calc = documentCalc( List.of(
                new DocumentCopyFieldMappingRule( List.of( "address", "city" ), List.of( "city" ), null ),
                new DocumentCopyFieldMappingRule( List.of( "items", "*", "name" ), List.of( "entries", "*", "label" ), null ) ) );
        var expected = List.of( "address.city > city", "items[].name > entries[].label" );
        assertLabels( calc, expected );
        assertLabels( calc.copy( calc.getTraitSet(), calc.getInput(), calc.getProgram() ), expected );
        assertLabels( EnumerableDocumentToDocumentMapping.create( reconstructionArgs( calc ), List.of( calc.getInput() ), calc.getCluster() ), expected );
        assertLabels( documentCalc( List.of() ), List.of() );
    }


    @Test
    void conversionLabelsIncludeVarcharLengthsAndDecimalParameters() {
        var inputType = FACTORY.builder().add( 10L, "name1", "name", FACTORY.createPolyType( PolyType.VARCHAR, 255 ) ).build();
        var targetType = FACTORY.builder().add( 10L, "name", null, FACTORY.createPolyType( PolyType.VARCHAR, 10 ) ).build();
        var defaultType = FACTORY.createArrayType( FACTORY.createPolyType( PolyType.ANY ), -1 );
        var conversion = REX.makeCall( targetType.getFields().get( 0 ).getType(), RelMappingConvertOperator.INSTANCE,
                REX.makeInputRef( inputType.getFields().get( 0 ).getType(), 0 ), REX.makeLiteral( "name" ), REX.makeLiteral( "Customers" ),
                REX.makeLiteral( "public.customers" ), REX.makeArray( defaultType, List.of() ) );
        var calc = calc( inputType, List.of( conversion ), targetType );
        var mapping = EnumerableRelToRelMapping.create( reconstructionArgs( calc ), List.of( calc.getInput() ), calc.getCluster() );
        assertLabels( mapping, List.of( "name (VARCHAR(255)) > name (VARCHAR(10))" ) );
        assertTrue( calc.serializePolyAlgebra( MAPPER, null ).at( "/arguments/exprs/value/displayValues" ).isMissingNode() );
        var document = documentCalc( List.of(
                new DocumentConvertFieldMappingRule( List.of( "name" ), List.of( "label" ), PolyType.VARCHAR, 10, null, null, false ),
                new DocumentConvertFieldMappingRule( List.of( "amount" ), List.of( "total" ), PolyType.DECIMAL, 12, 2, null, false ) ) );
        assertLabels( document, List.of( "name (ANY) > label (VARCHAR(10))", "amount (ANY) > total (DECIMAL(12, 2))" ) );
    }


    @Test
    void copyOnlyDocumentCalculationsBecomeMappingNodesWithoutChangingOrdinaryCalc() {
        var planner = new HepPlanner( new HepProgramBuilder().addRuleInstance( EnumerableMappingRule.INSTANCE ).build() );
        var expression = documentExpression( List.of( new DocumentCopyFieldMappingRule( List.of( "name" ), List.of( "customer" ), null ) ) );
        var calc = calc( DocProjectionTestSupport.INPUT, List.of( expression ), DocProjectionTestSupport.INPUT );
        assertTrue( calc.serializePolyAlgebra( MAPPER, null ).at( "/arguments/exprs/value/displayValues" ).isMissingNode() );
        planner.setRoot( calc );
        var mapped = assertInstanceOf( EnumerableDocumentToDocumentMapping.class, planner.findBestExp() );
        assertLabels( mapped, List.of( "name > customer" ) );
        planner.setRoot( mapped );
        assertInstanceOf( EnumerableDocumentToDocumentMapping.class, planner.findBestExp() );
    }


    @Test
    void mappingNodesRejectInputsFromTheWrongModelAndRequireOneInput() {
        var text = FACTORY.createPolyType( PolyType.VARCHAR, 40 );
        var inputType = FACTORY.builder().add( 10L, "name", "csv_name", text ).build();
        var relational = calc( inputType, List.of( REX.makeInputRef( text, 0 ) ), inputType );
        var document = documentCalc( List.of( new DocumentCopyFieldMappingRule( List.of( "name" ), List.of( "name" ), null ) ) );
        assertThrows( IllegalArgumentException.class, () -> new EnumerableDocumentToDocumentMapping(
                relational.getTraitSet(), relational.getInput(), relational.getProgram() ) );
        assertThrows( IllegalArgumentException.class, () -> new EnumerableRelToRelMapping(
                document.getTraitSet(), document.getInput(), document.getProgram() ) );
        assertThrows( IllegalArgumentException.class, () -> new EnumerableRelToDocumentMapping(
                document.getTraitSet(), document.getInput(), document.getProgram() ) );
        assertThrows( MappingException.class, () -> EnumerableRelToRelMapping.create( reconstructionArgs( relational ), List.of(), relational.getCluster() ) );
        assertThrows( MappingException.class, () -> EnumerableDocumentToDocumentMapping.create( reconstructionArgs( document ),
                List.of( document.getInput(), document.getInput() ), document.getCluster() ) );
        assertThrows( MappingException.class, () -> EnumerableRelToDocumentMapping.create( reconstructionArgs( relational ), List.of(), relational.getCluster() ) );
    }


    private static EnumerableCalc documentCalc( List<MappingRule> rules ) {
        var calc = calc( DocProjectionTestSupport.INPUT, List.of( documentExpression( rules ) ), DocProjectionTestSupport.INPUT );
        return EnumerableDocumentToDocumentMapping.create( reconstructionArgs( calc ), List.of( calc.getInput() ), calc.getCluster() );
    }


    private static RexNode documentExpression( List<MappingRule> rules ) {
        var mapping = new SchemaMapping( 1, "Customers", MappingKind.PHYSICAL_TO_LOGICAL, null, 2,
                DataModel.DOCUMENT, DataModel.DOCUMENT, rules, 3L, Map.of(), true );
        return MappingTransformRule.DOC_INSTANCE.projectDocument( mapping, DocProjectionTestSupport.INPUT, REX );
    }


    private static EnumerableCalc calc( AlgDataType inputType, List<RexNode> projects, AlgDataType outputType ) {
        var planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        var model = inputType.getFieldCount() == 1 && inputType.getFields().get( 0 ).getType().getPolyType() == PolyType.DOCUMENT
                ? ModelTrait.DOCUMENT : ModelTrait.RELATIONAL;
        var cluster = AlgCluster.create( planner, REX, planner.emptyTraitSet().replace( model ), null );
        var input = EnumerableValues.create( cluster, inputType, ImmutableList.of() );
        return EnumerableCalc.create( input, RexProgram.create( inputType, projects, null, outputType, REX ) );
    }


    private static PolyAlgArgs reconstructionArgs( EnumerableCalc calc ) {
        var args = calc.bindArguments();
        var serialized = args.serialize( calc, calc.getInput().getTupleType().getFieldNames(), MAPPER );
        var projects = args.getListArg( "projects", RexArg.class ).getArgs();
        var parsedProjects = new ArrayList<RexArg>();
        // The wire format puts list-level aliases on individual project arguments before they are parsed.
        for ( int i = 0; i < projects.size(); i++ ) {
            parsedProjects.add( new RexArg( projects.get( i ).getNode(), serialized.at( "/projects/value/args/" + i + "/value/alias" ).asText() ) );
        }
        return args.put( "projects", new ListArg<>( parsedProjects ) );
    }


    private static void assertLabels( EnumerableCalc calc, List<String> expected ) {
        var program = calc.getProgram();
        var args = calc.bindArguments().serialize( calc, calc.getInput().getTupleType().getFieldNames(), MAPPER );
        ObjectNode serialized = calc.serializePolyAlgebra( MAPPER, null );
        assertInstanceOf( EnumerableMapping.class, calc );
        assertEquals( calc.getModel(), calc.getPolyAlgDeclaration().model );
        assertEquals( calc instanceof EnumerableRelToRelMapping ? "E_REL_TO_REL_MAPPING" : "E_DOC_TO_DOC_MAPPING", serialized.path( "opName" ).asText() );
        assertEquals( MAPPER.valueToTree( expected ), serialized.at( "/arguments/exprs/value/displayValues" ) );
        assertEquals( args.at( "/exprs/value/args" ), serialized.at( "/arguments/exprs/value/args" ) );
        assertEquals( args.get( "projects" ), serialized.at( "/arguments/projects" ) );
        assertFalse( args.at( "/exprs/value" ).has( "displayValues" ) );
        assertSame( program, calc.getProgram() );
    }

}
