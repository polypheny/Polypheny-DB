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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.linq4j.tree.BlockBuilder;
import org.codehaus.commons.compiler.CompilerFactoryFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.AbstractAlgNode;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.enumerable.EnumerableAlg;
import org.polypheny.db.algebra.enumerable.EnumerableAlgImplementor;
import org.polypheny.db.algebra.enumerable.EnumerableConvention;
import org.polypheny.db.algebra.enumerable.EnumerableRelToDocumentMapping;
import org.polypheny.db.algebra.enumerable.EnumerableRelToDocumentMappingRule;
import org.polypheny.db.algebra.enumerable.EnumerableMapping;
import org.polypheny.db.algebra.enumerable.EnumerableMappingRule;
import org.polypheny.db.algebra.enumerable.EnumerableValues;
import org.polypheny.db.algebra.enumerable.JavaTupleFormat;
import org.polypheny.db.algebra.enumerable.PhysTypeImpl;
import org.polypheny.db.algebra.logical.document.LogicalRelToDocumentMappingTransform;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.exceptions.MappingException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.plan.hep.HepPlanner;
import org.polypheny.db.plan.hep.HepProgramBuilder;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexExecutorImpl;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.runtime.Bindable;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.DocumentConversions;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.util.BuiltInMethod;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.algebra.mapping.expression.RelToDocumentMappingExpressionBuilder;
import org.polypheny.db.catalog.mapping.binding.RelToDocumentMappingBinding;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentConversions;

class RelToDocumentExecutionTest {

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
    void readsColumnsWithLogicalAliasesUsingTheirRegisteredIdentity() {
        var aliased = column( 10, "name", PolyType.VARCHAR ).toBuilder().logicalName( "name1" ).build();
        var fixture = fixture( List.of( aliased ) );
        var expression = expression( fixture, mapping( List.of( copy( 10, "name" ) ) ) );
        assertEquals( doc( "{\"name\":\"Ada\"}" ), evaluate( expression, fixture.type(), new PolyValue[]{ PolyString.of( "Ada" ) } ) );
        assertEquals( "name1", aliased.logicalName );
        assertEquals( "name", aliased.name );
    }


    @Test
    void constructsNestedFieldsDirectlyAndKeepsInputUnchanged() {
        var fixture = fixture( List.of( column( 11, "city", PolyType.VARCHAR ), column( 10, "id", PolyType.INTEGER ) ) );
        var mapping = mapping( List.of( copy( 10, "customerId" ), copy( 11, "address", "city" ), copy( 11, "cityAlias" ),
                new DocumentConstantMappingRule( List.of( "status" ), PolyString.of( "active" ) ) ) );
        var expression = expression( fixture, mapping );
        var row = new PolyValue[]{ PolyString.of( "Zurich" ), PolyInteger.of( 7 ) };
        assertEquals( doc( "{\"customerId\":7,\"address\":{\"city\":\"Zurich\"},\"cityAlias\":\"Zurich\",\"status\":\"active\"}" ),
                evaluate( expression, fixture.type(), row ) );
        assertEquals( PolyString.of( "Zurich" ), row[0] );
        assertTrue( expression.toString().contains( "$1" ) );
        assertFalse( expression.toString().contains( "$documentMappingCopy" ) );
    }


    @Test
    void preservesExplicitAndJavaNullsWithoutUsingConversionDefaults() {
        var fixture = fixture( List.of( column( 10, "value", PolyType.VARCHAR ) ) );
        var mapping = mapping( List.of( copy( 10, "original" ), convert( PolyInteger.of( -1 ), false ) ) );
        for ( var value : java.util.Arrays.asList( null, PolyNull.NULL ) ) {
            assertEquals( doc( "{\"original\":null,\"converted\":null}" ), evaluate( expression( fixture, mapping ), fixture.type(), new PolyValue[]{ value } ) );
        }
    }


    @Test
    void copyUsesScalarDefaultOnlyForNullAndPreservesOriginalValues() {
        var fixture = fixture( List.of( column( 10, "value", PolyType.VARCHAR ) ) );
        for ( PolyValue fallback : List.of( PolyInteger.of( 0 ), PolyString.of( "unknown" ), PolyNull.NULL ) ) {
            var rule = new RelToDocumentCopyColumnMappingRule( 10, List.of( "result" ), fallback );
            var expression = expression( fixture, mapping( List.of( rule ) ) );
            for ( PolyValue value : java.util.Arrays.asList( null, PolyNull.NULL ) ) {
                assertEquals( fallback, evaluate( expression, fixture.type(), new PolyValue[]{ value } ).get( PolyString.of( "result" ) ) );
            }
            for ( var value : List.of( PolyString.of( "Ada" ), PolyString.of( "" ) ) ) {
                assertEquals( value, evaluate( expression, fixture.type(), new PolyValue[]{ value } ).get( PolyString.of( "result" ) ) );
            }
        }
    }


    @Test
    void convertsValuesAndPreservesFallbackTypes() {
        var fixture = fixture( List.of( column( 10, "value", PolyType.VARCHAR ) ) );
        assertEquals( doc( "{\"converted\":42}" ), evaluate( expression( fixture, mapping( List.of( convert( null, false ) ) ) ),
                fixture.type(), new PolyValue[]{ PolyString.of( "42" ) } ) );
        assertEquals( doc( "{\"converted\":\"-1\"}" ), evaluate( expression( fixture, mapping( List.of( convert( PolyString.of( "-1" ), false ) ) ) ),
                fixture.type(), new PolyValue[]{ PolyString.of( "bad" ) } ) );
        assertEquals( doc( "{\"converted\":null}" ), evaluate( expression( fixture, mapping( List.of( convert( PolyNull.NULL, false ) ) ) ),
                fixture.type(), new PolyValue[]{ PolyString.of( "bad" ) } ) );
    }


    @Test
    void returnsSuppliedScalarFallbacksForBigintAndDocumentTargetsThroughEnumerableCodegen() throws Exception {
        var fixture = fixture( List.of( column( 10, "value", PolyType.VARCHAR ) ) );
        for ( var target : List.of( PolyType.BIGINT, PolyType.DOCUMENT ) ) {
            for ( PolyValue fallback : List.of( PolyString.of( "failure" ), PolyString.of( "42" ), PolyString.of( "{\"reason\":\"failed\"}" ),
                    PolyInteger.of( -1 ), PolyBoolean.FALSE, PolyNull.NULL ) ) {
                var rule = new RelToDocumentConvertColumnMappingRule( 10, List.of( "converted" ), target, null, null, fallback, false );
                var mapping = mapping( List.of( rule ) );
                var expression = expression( fixture, mapping );
                assertEquals( fallback, evaluate( expression, fixture.type(), new PolyValue[]{ PolyString.of( "bad" ) } ).get( PolyString.of( "converted" ) ) );
                for ( var pref : EnumerableAlg.Prefer.values() ) {
                    var documents = execute( fixture, mapping, List.of( List.of( PolyString.of( "bad" ) ) ), pref );
                    assertEquals( fallback, documents.get( 0 ).asDocument().get( PolyString.of( "converted" ) ) );
                }
            }
        }
    }


    @Test
    void convertsJsonObjectsAndDocumentFallbacksThroughEnumerableCodegen() throws Exception {
        var fixture = fixture( List.of( column( 10, "address", PolyType.VARCHAR ) ) );
        var rule = new RelToDocumentConvertColumnMappingRule( 10, List.of( "address" ), PolyType.DOCUMENT, null, null,
                PolyString.of( "failure" ), false );
        for ( var pref : EnumerableAlg.Prefer.values() ) {
            assertEquals( List.of( doc( "{\"address\":{\"city\":\"Zurich\",\"zip\":\"8001\",\"tags\":[null,true,{\"n\":2}]}}" ),
                            doc( "{\"address\":\"failure\"}" ), doc( "{\"address\":null}" ) ),
                    execute( fixture, mapping( List.of( rule ) ), List.of(
                            List.of( PolyString.of( "{\"city\":\"Zurich\",\"zip\":\"8001\",\"tags\":[null,true,{\"n\":2}]}" ) ),
                            List.of( PolyString.of( "invalid" ) ), List.of( PolyNull.NULL ) ), pref ) );
        }
    }


    @Test
    void handlesInvalidDocumentConversionsWithTheExistingFailurePolicies() {
        var fixture = fixture( List.of( column( 10, "value", PolyType.VARCHAR ) ) );
        var rule = new RelToDocumentConvertColumnMappingRule( 10, List.of( "address" ), PolyType.DOCUMENT, null, null, null, false );
        var expression = expression( fixture, mapping( List.of( rule ) ) );
        for ( var text : List.of( "", " ", "bad", "{", "[]", "null", "true", "42", "\"text\"", "{} {}", "{\"a\":1} garbage",
                "{city:\"Zurich\"}", "{'city':'Zurich'}", "{\"n\":NaN}", "{\"n\":01}" ) ) {
            var error = assertThrows( MappingException.class, () -> evaluate( expression, fixture.type(), new PolyValue[]{ PolyString.of( text ) } ) );
            assertTrue( error.getMessage().contains( "value -> address" ) );
        }
        for ( PolyValue value : java.util.Arrays.asList( null, PolyNull.NULL ) ) {
            assertEquals( doc( "{\"address\":null}" ), evaluate( expression, fixture.type(), new PolyValue[]{ value } ) );
        }
        var nullDefault = new RelToDocumentConvertColumnMappingRule( 10, List.of( "address" ), PolyType.DOCUMENT, null, null, PolyNull.NULL, false );
        assertEquals( doc( "{\"address\":null}" ), evaluate( expression( fixture, mapping( List.of( nullDefault ) ) ), fixture.type(),
                new PolyValue[]{ PolyString.of( "[]" ) } ) );
        var errorDefault = new RelToDocumentConvertColumnMappingRule( 10, List.of( "address" ), PolyType.DOCUMENT, null, null, null, true );
        assertTrue( evaluate( expression( fixture, mapping( List.of( errorDefault ) ) ), fixture.type(), new PolyValue[]{ PolyString.of( "[]" ) } )
                .get( PolyString.of( "address" ) ).asDocument().containsKey( PolyString.of( "$conversionError" ) ) );
    }


    @Test
    void preservesJsonFieldNamesAndExactNumbers() {
        var value = DocumentConversions.convert( PolyString.of( "{\"$date\":\"literal\",\"nested\":{\"$numberLong\":\"7\"},"
                        + "\"large\":123456789012345678901234567890,\"fraction\":0.1234567890123456789}" ),
                PolyType.VARCHAR ).asDocument();
        assertEquals( PolyString.of( "literal" ), value.get( PolyString.of( "$date" ) ) );
        assertEquals( PolyString.of( "7" ), value.get( PolyString.of( "nested" ) ).asDocument().get( PolyString.of( "$numberLong" ) ) );
        assertEquals( new java.math.BigDecimal( "123456789012345678901234567890" ), value.get( PolyString.of( "large" ) ).asNumber().bigDecimalValue() );
        assertEquals( new java.math.BigDecimal( "0.1234567890123456789" ), value.get( PolyString.of( "fraction" ) ).asNumber().bigDecimalValue() );
    }


    @Test
    void reportsConversionFailuresWithMappingAndFieldContext() {
        var fixture = fixture( List.of( column( 10, "value", PolyType.VARCHAR ) ) );
        var plain = expression( fixture, mapping( List.of( convert( null, false ) ) ) );
        var error = assertThrows( MappingException.class, () -> evaluate( plain, fixture.type(), new PolyValue[]{ PolyString.of( "bad" ) } ) );
        assertTrue( error.getMessage().contains( "Customers" ) );
        assertTrue( error.getMessage().contains( "value -> converted" ) );
        var diagnostic = evaluate( expression( fixture, mapping( List.of( convert( null, true ) ) ) ), fixture.type(),
                new PolyValue[]{ PolyString.of( "bad" ) } );
        assertTrue( diagnostic.get( PolyString.of( "converted" ) ).asDocument().containsKey( PolyString.of( "$conversionError" ) ) );
    }


    @Test
    void preservesEveryRowForEmptyAndConstantOnlyMappings() throws Exception {
        var fixture = fixture( List.of( column( 10, "id", PolyType.INTEGER ) ) );
        var rows = List.of( List.<PolyValue>of( PolyInteger.of( 7 ) ), List.<PolyValue>of( PolyInteger.of( 7 ) ) );
        for ( var pref : EnumerableAlg.Prefer.values() ) {
            assertEquals( List.of( doc( "{}" ), doc( "{}" ) ), execute( fixture, mapping( List.of() ), rows, pref ) );
            var constant = new DocumentConstantMappingRule( List.of( "status" ), PolyString.of( "active" ) );
            assertEquals( List.of( doc( "{\"status\":\"active\"}" ), doc( "{\"status\":\"active\"}" ) ),
                    execute( fixture, mapping( List.of( constant ) ), rows, pref ) );
            var nullConstant = new DocumentConstantMappingRule( List.of( "empty" ), PolyNull.NULL );
            assertEquals( List.of( doc( "{\"empty\":null}" ), doc( "{\"empty\":null}" ) ),
                    execute( fixture, mapping( List.of( nullConstant ) ), rows, pref ) );
        }
        assertEquals( List.of(), execute( fixture, mapping( List.of() ), List.of(), EnumerableAlg.Prefer.ARRAY ) );
    }


    @Test
    void executesSingleAndMultiColumnInputsThroughEnumerableCodegen() throws Exception {
        for ( var columns : List.of( List.of( column( 10, "id", PolyType.INTEGER ) ),
                List.of( column( 11, "city", PolyType.VARCHAR ), column( 10, "id", PolyType.INTEGER ) ) ) ) {
            var fixture = fixture( columns );
            List<PolyValue> row = columns.size() == 1 ? List.of( PolyInteger.of( 7 ) ) : List.of( PolyString.of( "Zurich" ), PolyInteger.of( 7 ) );
            for ( var pref : EnumerableAlg.Prefer.values() ) {
                assertEquals( List.of( doc( "{\"id\":7}" ) ), execute( fixture, mapping( List.of( copy( 10, "id" ) ) ), List.of( row ), pref ) );
            }
        }
    }


    @Test
    void plannerSelectsTheDirectMappingImplementation() {
        var fixture = fixture( List.of( column( 10, "id", PolyType.INTEGER ) ) );
        var input = EnumerableValues.create( fixture.cluster(), fixture.type(), ImmutableList.of( ImmutableList.of( REX.makeLiteral( PolyInteger.of( 7 ) ) ) ) );
        var logical = LogicalRelToDocumentMappingTransform.create( input, mapping( List.of( copy( 10, "id" ) ) ), fixture.binding() );
        var planner = fixture.cluster().getPlanner();
        planner.addRule( EnumerableRelToDocumentMappingRule.INSTANCE );
        planner.setRoot( planner.changeTraits( logical, logical.getTraitSet().replace( EnumerableConvention.INSTANCE ) ) );
        var result = planner.findBestExp();
        assertInstanceOf( EnumerableRelToDocumentMapping.class, result );
        assertEquals( DataModel.DOCUMENT, result.getModel() );
        assertEquals( DataModel.RELATIONAL, result.getInput( 0 ).getModel() );
        assertInstanceOf( EnumerableMapping.class, result );
        var postPlanner = new HepPlanner( new HepProgramBuilder().addRuleInstance( EnumerableMappingRule.INSTANCE ).build() );
        postPlanner.setRoot( result );
        assertInstanceOf( EnumerableRelToDocumentMapping.class, postPlanner.findBestExp() );
    }


    @Test
    void displaysPhysicalSourcesAndTargetPathsWithoutChangingExecutableExpressions() {
        var address = column( 10, "address", PolyType.VARCHAR ).toBuilder().logicalName( "address1" ).build();
        var fixture = fixture( List.of( address, column( 11, "unused", PolyType.INTEGER ) ) );
        var input = EnumerableValues.create( fixture.cluster(), fixture.type(), ImmutableList.of() );
        var rules = List.<MappingRule>of(
                new RelToDocumentConvertColumnMappingRule( 10, List.of( "customer", "address" ), PolyType.DOCUMENT, null, null, PolyNull.NULL, false ),
                new RelToDocumentCopyColumnMappingRule( 10, List.of( "rawAddress" ), PolyString.of( "unknown" ) ),
                copy( 10, "original" ), new DocumentConstantMappingRule( List.of( "origin", "system" ), PolyString.of( "CRM" ) ) );
        var logical = LogicalRelToDocumentMappingTransform.create( input, mapping( rules ), fixture.binding() );
        var physical = (EnumerableRelToDocumentMapping) EnumerableRelToDocumentMappingRule.INSTANCE.convert( logical );
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var labels = mapper.valueToTree( List.of( "address (VARCHAR(40)) > customer.address (DOCUMENT)", "address > rawAddress", "address > original", "Constant > origin.system" ) );
        var program = physical.getProgram();
        var args = physical.bindArguments();
        var serialized = physical.serializePolyAlgebra( mapper, null );
        assertEquals( "E_REL_TO_DOC_MAPPING", serialized.path( "opName" ).asText() );
        assertEquals( DataModel.DOCUMENT, physical.getPolyAlgDeclaration().model );
        assertEquals( labels, serialized.at( "/arguments/exprs/value/displayValues" ) );
        assertEquals( args.serialize( physical, input.getTupleType().getFieldNames(), mapper ).at( "/exprs/value/args" ),
                serialized.at( "/arguments/exprs/value/args" ) );
        assertSame( program, physical.getProgram() );
        assertEquals( labels, physical.copy( physical.getTraitSet(), input, program ).serializePolyAlgebra( mapper, null )
                .at( "/arguments/exprs/value/displayValues" ) );
        var restored = EnumerableRelToDocumentMapping.create( args, List.of( input ), fixture.cluster() );
        assertEquals( labels, restored.serializePolyAlgebra( mapper, null ).at( "/arguments/exprs/value/displayValues" ) );
        var sourceValue = PolyString.of( "{\"city\":\"Zurich\"}" );
        var result = evaluate( restored.getProgram().expandLocalRef( restored.getProgram().getProjectList().get( 0 ) ), fixture.type(),
                new PolyValue[]{ sourceValue, PolyInteger.of( 5 ) } );
        assertEquals( doc( "{\"address\":{\"city\":\"Zurich\"}}" ), result.get( PolyString.of( "customer" ) ) );
        assertEquals( sourceValue, result.get( PolyString.of( "rawAddress" ) ) );
        assertEquals( sourceValue, result.get( PolyString.of( "original" ) ) );
        assertEquals( doc( "{\"system\":\"CRM\"}" ), result.get( PolyString.of( "origin" ) ) );
        var empty = LogicalRelToDocumentMappingTransform.create( input, mapping( List.of() ), fixture.binding() );
        assertEquals( mapper.createArrayNode(), EnumerableRelToDocumentMappingRule.INSTANCE.convert( empty ).serializePolyAlgebra( mapper, null )
                .at( "/arguments/exprs/value/displayValues" ) );
    }


    @Test
    void acceptsNativeScalarInputWithoutAnArrayCast() throws Exception {
        var fixture = fixture( List.of( column( 10, "id", PolyType.INTEGER ) ) );
        assertEquals( List.of( doc( "{\"id\":7}" ) ), execute( fixture, mapping( List.of( copy( 10, "id" ) ) ),
                new NativeScalarInput( fixture ), EnumerableAlg.Prefer.ARRAY ) );
    }


    private static List<PolyDocument> execute( Fixture fixture, SchemaMapping mapping, List<List<PolyValue>> rows, EnumerableAlg.Prefer pref ) throws Exception {
        var tuples = ImmutableList.<ImmutableList<RexLiteral>>builder();
        for ( var row : rows ) {
            tuples.add( row.stream().map( value -> value.isNull() ? REX.constantNull() : REX.makeLiteral( value ) ).collect( ImmutableList.toImmutableList() ) );
        }
        var input = EnumerableValues.create( fixture.cluster(), fixture.type(), tuples.build() );
        return execute( fixture, mapping, input, pref );
    }


    private static List<PolyDocument> execute( Fixture fixture, SchemaMapping mapping, AlgNode input, EnumerableAlg.Prefer pref ) throws Exception {
        var logical = LogicalRelToDocumentMappingTransform.create( input, mapping, fixture.binding() );
        assertEquals( DataModel.DOCUMENT, logical.getModel() );
        assertEquals( DataModel.RELATIONAL, input.getModel() );
        var physical = (EnumerableRelToDocumentMapping) EnumerableRelToDocumentMappingRule.INSTANCE.convert( logical );
        assertEquals( DataModel.DOCUMENT, physical.getModel() );
        assertSame( input, physical.getInput() );
        var parameters = new HashMap<String, Object>();
        var implementor = new EnumerableAlgImplementor( REX, parameters );
        var generated = implementor.implementRoot( physical, pref );
        var evaluator = CompilerFactoryFactory.getDefaultCompilerFactory().newClassBodyEvaluator();
        evaluator.setImplementedInterfaces( new Class[]{ Bindable.class } );
        evaluator.setParentClassLoader( RelToDocumentExecutionTest.class.getClassLoader() );
        var bindable = (Bindable<?>) evaluator.createInstance( new java.io.StringReader( Expressions.toString( generated.memberDeclarations, "\n", false ) ) );
        var result = new ArrayList<PolyDocument>();
        try ( var enumerator = bindable.bind( context( null, parameters ) ).enumerator() ) {
            while ( enumerator.moveNext() ) {
                Object current = enumerator.current();
                PolyValue value = current instanceof PolyValue[] tuple ? tuple[0] : (PolyValue) current;
                result.add( value.asDocument() );
            }
        }
        return result;
    }


    private static PolyDocument evaluate( RexNode expression, AlgDataType input, PolyValue[] row ) {
        var executable = new RexExecutorImpl( null ).getExecutable( REX, List.of( expression ), input );
        return ((PolyValue) executable.getFunction().apply( context( row, Map.of() ) )[0]).asDocument();
    }


    private static DataContext context( PolyValue[] row, Map<String, Object> parameters ) {
        return (DataContext) Proxy.newProxyInstance( DataContext.class.getClassLoader(), new Class[]{ DataContext.class }, ( proxy, method, arguments ) -> {
            if ( method.getName().equals( "getTypeFactory" ) ) {
                return FACTORY;
            }
            if ( method.getName().equals( "get" ) ) {
                return "inputRecord".equals( arguments[0] ) ? row : parameters.get( arguments[0] );
            }
            return null;
        } );
    }


    private static RexNode expression( Fixture fixture, SchemaMapping mapping ) {
        return new RelToDocumentMappingExpressionBuilder( mapping, fixture.binding(), fixture.type(), REX ).project();
    }


    private static PhysicalColumn column( long id, String name, PolyType type ) {
        return PhysicalColumn.builder().id( id ).name( name ).logicalName( name ).allocId( 100 ).logicalEntityId( 130 ).adapterId( 150 )
                .position( (int) id ).type( type ).length( type == PolyType.VARCHAR ? 40 : null ).nullable( true ).build();
    }


    private static Fixture fixture( List<PhysicalColumn> columns ) {
        var planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        var cluster = AlgCluster.create( planner, REX, planner.emptyTraitSet().replace( Convention.NONE ).replace( ModelTrait.RELATIONAL ), null );
        var builder = FACTORY.builder();
        var indexed = new HashMap<Long, PhysicalColumn>();
        for ( var column : columns ) {
            builder.add( column.id, column.logicalName, column.name, column.getAlgDataType( FACTORY ) );
            indexed.put( column.id, column );
        }
        return new Fixture( cluster, builder.build(), new RelToDocumentMappingBinding( 1, 100, 130, 150, 160, indexed ) );
    }


    private record Fixture( AlgCluster cluster, AlgDataType type, RelToDocumentMappingBinding binding ) {
    }


    private static final class NativeScalarInput extends AbstractAlgNode implements EnumerableAlg {

        private final Fixture fixture;

        private NativeScalarInput( Fixture fixture ) {
            super( fixture.cluster(), fixture.cluster().traitSetOf( EnumerableConvention.INSTANCE ).replace( ModelTrait.RELATIONAL ) );
            this.fixture = fixture;
            this.rowType = fixture.type();
        }

        @Override
        public AlgNode copy( AlgTraitSet traits, List<AlgNode> inputs ) {
            return new NativeScalarInput( fixture );
        }

        @Override
        public String algCompareString() {
            return "NativeScalarInput$" + getTupleType();
        }

        @Override
        public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
            var block = new BlockBuilder();
            block.add( Expressions.return_( null, Expressions.call( BuiltInMethod.AS_ENUMERABLE.method,
                    Expressions.newArrayInit( PolyInteger.class, List.of( PolyInteger.of( 7 ).asExpression() ) ) ) ) );
            return implementor.result( PhysTypeImpl.of( implementor.getTypeFactory(), getTupleType(), JavaTupleFormat.SCALAR ), block.toBlock() );
        }
    }


    private static RelToDocumentCopyColumnMappingRule copy( long id, String... path ) {
        return new RelToDocumentCopyColumnMappingRule( id, List.of( path ), null );
    }


    private static RelToDocumentConvertColumnMappingRule convert( PolyValue fallback, boolean error ) {
        return new RelToDocumentConvertColumnMappingRule( 10, List.of( "converted" ), PolyType.INTEGER, null, null, fallback, error );
    }


    private static SchemaMapping mapping( List<MappingRule> rules ) {
        return new SchemaMapping( 1, "Customers", MappingKind.PHYSICAL_TO_LOGICAL, null, 201, DataModel.RELATIONAL, DataModel.DOCUMENT,
                rules, 100L, Map.of(), true );
    }


    private static PolyDocument doc( String json ) {
        return PolyValue.fromJson( json ).asDocument();
    }

}

