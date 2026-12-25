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
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.linq4j.tree.Blocks;
import org.apache.calcite.linq4j.tree.Expressions;
import org.codehaus.commons.compiler.CompilerFactoryFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.AbstractAlgNode;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.enumerable.EnumerableAlg;
import org.polypheny.db.algebra.enumerable.EnumerableAlgImplementor;
import org.polypheny.db.algebra.enumerable.EnumerableCalc;
import org.polypheny.db.algebra.enumerable.EnumerableConvention;
import org.polypheny.db.algebra.enumerable.EnumerableDocumentToDocumentMapping;
import org.polypheny.db.algebra.enumerable.EnumerableMapping;
import org.polypheny.db.algebra.enumerable.EnumerableRelToDocumentMapping;
import org.polypheny.db.algebra.enumerable.EnumerableRelToRelMapping;
import org.polypheny.db.algebra.enumerable.JavaTupleFormat;
import org.polypheny.db.algebra.enumerable.PhysTypeImpl;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.rules.MappingTransformRule;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexProgram;
import org.polypheny.db.rex.RexProgramBuilder;
import org.polypheny.db.runtime.Bindable;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.algebra.mapping.expression.RelToDocumentMappingExpressionBuilder;
import org.polypheny.db.algebra.mapping.operator.RelMappingConvertOperator;
import org.polypheny.db.catalog.mapping.binding.RelToDocumentMappingBinding;

public class EnumerableMappingExecutionTest {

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


    @ParameterizedTest
    @EnumSource(Direction.class)
    void evaluatesTheMappingOnlyOnceAtEachRow( Direction direction ) throws Exception {
        var fixture = fixture( direction );
        try ( var cursor = compile( fixture.mapping() ).enumerator() ) {
            assertTrue( cursor.moveNext() );
            assertEquals( 0, fixture.source().reads );
            var first = cursor.current();
            assertEquals( fixture.expected( 1 ), first[0] );
            assertSame( first, cursor.current() );
            assertSame( first, cursor.current() );
            assertEquals( 1, fixture.source().reads );

            assertTrue( cursor.moveNext() );
            assertEquals( 1, fixture.source().reads );
            var second = cursor.current();
            assertEquals( fixture.expected( 2 ), second[0] );
            assertNotSame( first, second );
            assertSame( second, cursor.current() );
            assertEquals( 2, fixture.source().reads );
            assertFalse( cursor.moveNext() );
        }
        assertEquals( 1, fixture.source().closes );
    }


    @ParameterizedTest
    @EnumSource(Direction.class)
    void filterAndResultRetrievalShareTheMappedRow( Direction direction ) throws Exception {
        var fixture = fixture( direction );
        var mongo = QueryLanguage.from( "mongo" );
        RexNode value = REX.makeInputRef( fixture.mapping().getTupleType().getFields().get( 0 ).getType(), 0 );
        if ( direction != Direction.REL_TO_REL ) {
            var pathType = FACTORY.createArrayType( FACTORY.createPolyType( PolyType.VARCHAR, 255 ), -1 );
            value = REX.makeCall( FACTORY.createPolyType( PolyType.ANY ), OperatorRegistry.get( mongo, OperatorName.MQL_QUERY_VALUE ),
                    value, REX.makeArray( pathType, List.of( PolyString.of( "number" ) ) ) );
        }
        var predicate = REX.makeCall( FACTORY.createPolyType( PolyType.BOOLEAN ), OperatorRegistry.get( mongo, OperatorName.MQL_EQUALS ),
                value, REX.makeLiteral( PolyInteger.of( 2 ) ) );
        var program = new RexProgramBuilder( fixture.mapping().getTupleType(), REX );
        program.addIdentity();
        program.addCondition( predicate );
        var filtered = EnumerableCalc.create( fixture.mapping(), program.getProgram() );
        try ( var cursor = compile( filtered ).enumerator() ) {
            assertTrue( cursor.moveNext() );
            assertEquals( 2, fixture.source().reads ); // Rejected row 1 and accepted row 2.
            assertEquals( fixture.expected( 2 ), cursor.current()[0] );
            assertEquals( fixture.expected( 2 ), cursor.current()[0] );
            assertEquals( 2, fixture.source().reads );
            assertFalse( cursor.moveNext() );
        }
    }


    @ParameterizedTest
    @EnumSource(Direction.class)
    void resetAndSeparateEnumeratorsHaveIndependentCaches( Direction direction ) throws Exception {
        var fixture = fixture( direction );
        var enumerable = compile( fixture.mapping() );
        try ( var first = enumerable.enumerator(); var second = enumerable.enumerator() ) {
            assertTrue( first.moveNext() );
            var original = first.current();
            assertTrue( second.moveNext() );
            var independent = second.current();
            assertNotSame( original, independent );
            assertSame( original, first.current() );
            assertEquals( 2, fixture.source().reads );

            second.reset();
            assertTrue( second.moveNext() );
            var afterReset = second.current();
            assertEquals( fixture.expected( 1 ), afterReset[0] );
            assertNotSame( independent, afterReset );
            assertSame( afterReset, second.current() );
            assertSame( original, first.current() );
            assertEquals( 3, fixture.source().reads );
            assertEquals( 1, fixture.source().resets );
        }
        assertEquals( 2, fixture.source().closes );
    }


    @ParameterizedTest
    @EnumSource(Direction.class)
    void advancingWithoutReadingDoesNotEvaluateTheSkippedRow( Direction direction ) throws Exception {
        var fixture = fixture( direction );
        try ( var cursor = compile( fixture.mapping() ).enumerator() ) {
            assertTrue( cursor.moveNext() );
            assertTrue( cursor.moveNext() );
            assertEquals( 0, fixture.source().reads );
            assertEquals( fixture.expected( 2 ), cursor.current()[0] );
            assertEquals( 1, fixture.source().reads );
            assertFalse( cursor.moveNext() );
            cursor.reset();
            assertTrue( cursor.moveNext() );
            assertEquals( fixture.expected( 1 ), cursor.current()[0] );
            assertEquals( 2, fixture.source().reads );
        }
    }


    private static Fixture fixture( Direction direction ) {
        boolean documentInput = direction == Direction.DOC_TO_DOC;
        var sourceModel = documentInput ? ModelTrait.DOCUMENT : ModelTrait.RELATIONAL;
        var planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        var cluster = AlgCluster.create( planner, REX, planner.emptyTraitSet().replace( Convention.NONE ).replace( sourceModel ), null );
        var text = FACTORY.createPolyType( PolyType.VARCHAR, 40 );
        var inputType = documentInput ? DocumentType.ofId() : FACTORY.builder().add( 10L, "value", "value", text ).build();
        var source = new TrackingEnumerable( documentInput
                ? List.of( new PolyValue[]{ PolyValue.fromJson( "{\"value\":\"1\"}" ) }, new PolyValue[]{ PolyValue.fromJson( "{\"value\":\"2\"}" ) } )
                : List.of( new PolyValue[]{ PolyString.of( "1" ) }, new PolyValue[]{ PolyString.of( "2" ) } ) );
        var input = new Source( cluster, inputType, sourceModel, source );
        var integer = FACTORY.createPolyType( PolyType.INTEGER );
        RexNode expression;
        AlgDataType outputType;
        if ( direction == Direction.REL_TO_REL ) {
            var defaultsType = FACTORY.createArrayType( FACTORY.createPolyType( PolyType.ANY ), -1 );
            expression = REX.makeCall( integer, RelMappingConvertOperator.INSTANCE, REX.makeInputRef( text, 0 ), REX.makeLiteral( "number" ),
                    REX.makeLiteral( "Numbers" ), REX.makeLiteral( "public.numbers" ), REX.makeArray( defaultsType, List.of() ) );
            outputType = FACTORY.builder().add( 10L, "number", null, integer ).build();
        } else {
            outputType = DocumentType.ofId();
            var mapping = new SchemaMapping( 1, "Numbers", MappingKind.PHYSICAL_TO_LOGICAL, null, 201,
                    sourceModel.dataModel(), DataModel.DOCUMENT,
                    documentInput
                            ? List.of( new DocumentConvertFieldMappingRule( List.of( "value" ), List.of( "number" ), PolyType.INTEGER, null, null, null, false ) )
                            : List.of( new RelToDocumentConvertColumnMappingRule( 10, List.of( "number" ), PolyType.INTEGER, null, null, null, false ) ),
                    100L, Map.of(), true );
            if ( documentInput ) {
                expression = MappingTransformRule.DOC_INSTANCE.projectDocument( mapping, inputType, REX );
            } else {
                var column = PhysicalColumn.builder().id( 10 ).name( "value" ).logicalName( "value" ).allocId( 100 ).logicalEntityId( 130 )
                        .adapterId( 150 ).position( 0 ).type( PolyType.VARCHAR ).length( 40 ).nullable( false ).build();
                var binding = new RelToDocumentMappingBinding( 1, 100, 130, 150, 160, Map.of( 10L, column ) );
                expression = new RelToDocumentMappingExpressionBuilder( mapping, binding, inputType, REX ).project();
            }
        }
        var program = RexProgram.create( inputType, List.of( expression ), null, outputType, REX );
        var traits = input.getTraitSet();
        EnumerableMapping mapping = switch ( direction ) {
            case REL_TO_REL -> new EnumerableRelToRelMapping( traits, input, program );
            case DOC_TO_DOC -> new EnumerableDocumentToDocumentMapping( traits, input, program );
            case REL_TO_DOC -> new EnumerableRelToDocumentMapping( traits, input, program );
        };
        return new Fixture( mapping, source, direction );
    }


    @SuppressWarnings("unchecked")
    private static Enumerable<PolyValue[]> compile( EnumerableAlg plan ) throws Exception {
        var parameters = new HashMap<String, Object>();
        var generated = new EnumerableAlgImplementor( REX, parameters ).implementRoot( plan, EnumerableAlg.Prefer.ARRAY );
        var evaluator = CompilerFactoryFactory.getDefaultCompilerFactory().newClassBodyEvaluator();
        evaluator.setImplementedInterfaces( new Class[]{ Bindable.class } );
        evaluator.setParentClassLoader( EnumerableMappingExecutionTest.class.getClassLoader() );
        var executable = (Bindable<PolyValue[]>) evaluator.createInstance( new java.io.StringReader(
                Expressions.toString( generated.memberDeclarations, "\n", false ) ) );
        var context = (DataContext) Proxy.newProxyInstance( DataContext.class.getClassLoader(), new Class[]{ DataContext.class },
                ( proxy, method, arguments ) -> switch ( method.getName() ) {
                    case "getTypeFactory" -> FACTORY;
                    case "get" -> parameters.get( arguments[0] );
                    default -> null;
                } );
        return executable.bind( context );
    }


    enum Direction {
        REL_TO_REL, DOC_TO_DOC, REL_TO_DOC
    }


    private record Fixture( EnumerableMapping mapping, TrackingEnumerable source, Direction direction ) {

        PolyValue expected( int value ) {
            return direction == Direction.REL_TO_REL ? PolyInteger.of( value ) : PolyValue.fromJson( "{\"number\":" + value + "}" );
        }

    }


    private static class TrackingEnumerable extends AbstractEnumerable<PolyValue[]> {

        private final List<PolyValue[]> rows;
        private int reads;
        private int resets;
        private int closes;


        private TrackingEnumerable( List<PolyValue[]> rows ) {
            this.rows = rows;
        }


        @Override
        public Enumerator<PolyValue[]> enumerator() {
            var delegate = Linq4j.asEnumerable( rows ).enumerator();
            return new Enumerator<>() {
                @Override
                public PolyValue[] current() {
                    reads++;
                    return delegate.current();
                }


                @Override
                public boolean moveNext() {
                    return delegate.moveNext();
                }


                @Override
                public void reset() {
                    resets++;
                    delegate.reset();
                }


                @Override
                public void close() {
                    closes++;
                    delegate.close();
                }
            };
        }

    }


    private static class Source extends AbstractAlgNode implements EnumerableAlg {

        private final TrackingEnumerable source;


        private Source( AlgCluster cluster, AlgDataType type, ModelTrait model, TrackingEnumerable source ) {
            super( cluster, cluster.traitSetOf( EnumerableConvention.INSTANCE ).replace( model ) );
            this.rowType = type;
            this.source = source;
        }


        @Override
        public AlgNode copy( AlgTraitSet traits, List<AlgNode> inputs ) {
            return new Source( getCluster(), getTupleType(), traits.getTrait( ModelTraitDef.INSTANCE ), source );
        }


        @Override
        public String algCompareString() {
            return "MappingExecutionSource$" + getTupleType();
        }


        @Override
        public Result implement( EnumerableAlgImplementor implementor, Prefer pref ) {
            return implementor.result( PhysTypeImpl.of( FACTORY, getTupleType(), JavaTupleFormat.ARRAY ),
                    Blocks.toBlock( Expressions.return_( null, implementor.stash( source, Enumerable.class ) ) ) );
        }

    }

}
