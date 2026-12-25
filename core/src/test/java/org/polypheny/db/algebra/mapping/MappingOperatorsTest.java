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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.logical.document.LogicalDocumentProject;
import org.polypheny.db.algebra.logical.document.LogicalDocumentValues;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.polyalg.PolyAlgUtils;
import org.polypheny.db.algebra.polyalg.parser.PolyAlgParser;
import org.polypheny.db.algebra.polyalg.parser.PolyAlgToAlgConverter;
import org.polypheny.db.algebra.polyalg.parser.nodes.PolyAlgNode;
import org.polypheny.db.catalog.exceptions.MappingExecutionException;
import org.polypheny.db.catalog.exceptions.MappingMissingException;
import org.polypheny.db.information.InformationPolyAlg.PlanType;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexExecutorImpl;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.Litmus;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingConvertOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingCopyOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingProjectOperator;
import org.polypheny.db.algebra.mapping.operator.RelMappingConvertOperator;


class MappingOperatorsTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        DocProjectionTestSupport.ensureCodegenLanguages();
    }


    @Test
    void validatesBothConversionFormsAndDocumentAssemblyOperands() {
        for ( int count = 0; count <= 8; count++ ) {
            assertEquals( count == 3 || count == 4, DocumentMappingCopyOperator.INSTANCE.validRexOperands( count, Litmus.IGNORE ) );
            assertEquals( count == 5, RelMappingConvertOperator.INSTANCE.validRexOperands( count, Litmus.IGNORE ) );
            assertEquals( count == 8, DocumentMappingConvertOperator.INSTANCE.validRexOperands( count, Litmus.IGNORE ) );
            assertEquals( count >= 5, DocumentMappingProjectOperator.INSTANCE.validRexOperands( count, Litmus.IGNORE ) );
        }
        assertThrows( AssertionError.class, () -> RelMappingConvertOperator.INSTANCE.validRexOperands( 6, Litmus.THROW ) );
        assertThrows( AssertionError.class, () -> DocumentMappingConvertOperator.INSTANCE.validRexOperands( 4, Litmus.THROW ) );
    }


    @Test
    void executesDistinctConversionOperatorsAndPreservesScalarNullability() {
        var rex = DocProjectionTestSupport.REX;
        var factory = DocProjectionTestSupport.TYPE_FACTORY;
        var integer = factory.createPolyType( PolyType.INTEGER );
        var scalar = (RexCall) rex.makeCall( integer, RelMappingConvertOperator.INSTANCE, rex.makeLiteral( "42" ), rex.makeLiteral( "amount" ),
                rex.makeLiteral( "Payments" ), rex.makeLiteral( "public.payments" ), rex.makeArray( rex.getTypeFactory().createArrayType( rex.getTypeFactory().createPolyType( PolyType.ANY ), -1 ), List.of() ) );
        var document = documentConversion( List.of( PolyString.of( "42" ) ) );
        assertNotSame( scalar.getOperator(), document.getOperator() );
        assertEquals( OperatorName.REL_MAPPING_CONVERT, scalar.getOperator().getOperatorName() );
        assertEquals( OperatorName.DOCUMENT_MAPPING_CONVERT, document.getOperator().getOperatorName() );
        assertEquals( Kind.REL_MAPPING_CONVERT, scalar.getKind() );
        assertEquals( Kind.DOCUMENT_MAPPING_CONVERT, document.getKind() );
        assertEquals( PolyInteger.of( 42 ), evaluate( scalar ) );
        assertEquals( PolyList.of( PolyInteger.of( 42 ) ), evaluate( document ) );
        assertEquals( PolyList.of(), evaluate( documentConversion( List.of() ) ) );

        var nullable = factory.createTypeWithNullability( integer, true );
        var nullValue = rex.makeNullLiteral( factory.createPolyType( PolyType.VARCHAR ) );
        assertNull( evaluate( rex.makeCall( nullable, RelMappingConvertOperator.INSTANCE, nullValue, rex.makeLiteral( "amount" ),
                rex.makeLiteral( "Payments" ), rex.makeLiteral( "public.payments" ), rex.makeArray( rex.getTypeFactory().createArrayType( rex.getTypeFactory().createPolyType( PolyType.ANY ), -1 ), List.of() ) ) ) );
        var required = rex.makeCall( integer, RelMappingConvertOperator.INSTANCE, nullValue, rex.makeLiteral( "amount" ),
                rex.makeLiteral( "Payments" ), rex.makeLiteral( "public.payments" ), rex.makeArray( rex.getTypeFactory().createArrayType( rex.getTypeFactory().createPolyType( PolyType.ANY ), -1 ), List.of() ) );
        assertThrows( MappingExecutionException.class, () -> evaluate( required ) );
    }


    @Test
    void usesRelationalDefaultsForFailedConversionsAndRejectedNulls() {
        var rex = DocProjectionTestSupport.REX;
        var factory = DocProjectionTestSupport.TYPE_FACTORY;
        var integer = factory.createPolyType( PolyType.INTEGER );
        var defaultsType = factory.createArrayType( factory.createTypeWithNullability( factory.createPolyType( PolyType.ANY ), true ), -1 );
        for ( RexNode input : List.of( rex.makeLiteral( "bad" ), rex.makeNullLiteral( factory.createPolyType( PolyType.VARCHAR ) ) ) ) {
            var expression = rex.makeCall( integer, RelMappingConvertOperator.INSTANCE, input, rex.makeLiteral( "amount" ),
                    rex.makeLiteral( "Payments" ), rex.makeLiteral( "public.payments" ), rex.makeArray( defaultsType, List.of( PolyInteger.of( 0 ) ) ) );
            assertEquals( PolyInteger.of( 0 ), evaluate( expression ) );
        }
        var nullable = factory.createTypeWithNullability( integer, true );
        var expression = rex.makeCall( nullable, RelMappingConvertOperator.INSTANCE, rex.makeNullLiteral( integer ), rex.makeLiteral( "amount" ),
                rex.makeLiteral( "Payments" ), rex.makeLiteral( "public.payments" ), rex.makeArray( defaultsType, List.of( PolyInteger.of( 7 ) ) ) );
        assertNull( evaluate( expression ) );
        var explicitNull = rex.makeCall( nullable, RelMappingConvertOperator.INSTANCE, rex.makeLiteral( "bad" ), rex.makeLiteral( "amount" ),
                rex.makeLiteral( "Payments" ), rex.makeLiteral( "public.payments" ),
                rex.makeArray( defaultsType, List.of( org.polypheny.db.type.entity.PolyNull.NULL ) ) );
        assertNull( evaluate( explicitNull ) );
    }


    @Test
    void requiresAnExplicitRelationalResultTypeAndInfersTheDocumentWrapperType() {
        var factory = DocProjectionTestSupport.TYPE_FACTORY;
        var varchar = factory.createPolyType( PolyType.VARCHAR );
        assertThrows( MappingMissingException.class, () -> RelMappingConvertOperator.INSTANCE.inferReturnType(
                factory, List.of( varchar, varchar, varchar, varchar ) ) );
        var conversion = documentConversion( List.of( PolyString.of( "42" ) ) );
        assertSame( conversion.getOperands().get( 0 ).getType(), conversion.getType() );
    }


    @Test
    void describesBothConversionFormsWithoutTreatingPathsAsColumnNames() {
        var conversion = documentConversion( List.of( PolyString.of( "42" ) ) );
        assertEquals( "amount → INTEGER", PolyAlgUtils.describeMappingConversion( conversion, List.of() ) );
        assertTrue( PolyAlgUtils.digestWithNames( conversion, List.of() ).contains( "$documentMappingConvert(" ) );
        assertEquals( Kind.DOCUMENT_MAPPING_CONVERT, conversion.getKind() );
        assertSame( DocumentMappingConvertOperator.INSTANCE, OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.DOCUMENT_MAPPING_CONVERT ) );
    }


    @Test
    void roundTripsDocumentConversionsThroughPolyAlgebra() throws Exception {
        var planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        var cluster = AlgCluster.createDocument( planner, DocProjectionTestSupport.REX, null );
        var values = LogicalDocumentValues.create( cluster, List.of( PolyDocument.fromJson( "{\"_id\":\"one\"}" ).asDocument() ) );
        var plan = LogicalDocumentProject.create( values, Map.of( "converted", documentConversion( List.of( PolyString.of( "42" ) ) ) ), List.of(), Map.of() );
        var serialized = plan.buildPolyAlgebra( "" );
        var parsed = new PolyAlgToAlgConverter( PlanType.LOGICAL, null, cluster ).convert( (PolyAlgNode) PolyAlgParser.create( serialized ).parseQuery() );
        var conversion = assertInstanceOf( RexCall.class, assertInstanceOf( LogicalDocumentProject.class, parsed.alg ).includes.get( "converted" ) );
        assertSame( DocumentMappingConvertOperator.INSTANCE, conversion.getOperator() );
        assertEquals( PolyList.of( PolyInteger.of( 42 ) ), evaluate( conversion ) );
    }


    @Test
    void roundTripsRelationalConversionTargetTypeThroughPolyAlgebra() throws Exception {
        var planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        var rex = DocProjectionTestSupport.REX;
        var cluster = AlgCluster.create( planner, rex, planner.emptyTraitSet().replace( ModelTrait.RELATIONAL ), null );
        var targetType = DocProjectionTestSupport.TYPE_FACTORY.createPolyType( PolyType.DECIMAL, 12, 3 );
        var original = rex.makeCall( targetType, RelMappingConvertOperator.INSTANCE, rex.makeLiteral( "42" ), rex.makeLiteral( "amount" ),
                rex.makeLiteral( "Payments" ), rex.makeLiteral( "public.payments" ), rex.makeArray( rex.getTypeFactory().createArrayType( rex.getTypeFactory().createPolyType( PolyType.ANY ), -1 ), List.of() ) );
        var plan = LogicalRelProject.create( LogicalRelValues.createOneRow( cluster ), List.of( original ), List.of( "converted" ) );
        var parsed = new PolyAlgToAlgConverter( PlanType.LOGICAL, null, cluster ).convert(
                (PolyAlgNode) PolyAlgParser.create( plan.buildPolyAlgebra( "" ) ).parseQuery() );
        var conversion = assertInstanceOf( RexCall.class, assertInstanceOf( LogicalRelProject.class, parsed.alg ).getProjects().get( 0 ) );
        assertSame( RelMappingConvertOperator.INSTANCE, conversion.getOperator() );
        assertEquals( targetType, conversion.getType() );
        assertEquals( evaluate( original ), evaluate( conversion ) );
    }


    private static RexCall documentConversion( List<PolyValue> values ) {
        var rex = DocProjectionTestSupport.REX;
        var factory = DocProjectionTestSupport.TYPE_FACTORY;
        var fieldType = factory.createArrayType( factory.createTypeWithNullability( factory.createPolyType( PolyType.ANY ), true ), -1 );
        var pathType = factory.createArrayType( factory.createPolyType( PolyType.VARCHAR, 255 ), -1 );
        return (RexCall) rex.makeCall( DocumentMappingConvertOperator.INSTANCE, rex.makeArray( fieldType, values ),
                rex.makeArray( pathType, List.of( PolyString.of( "amount" ) ) ), rex.makeLiteral( "INTEGER" ),
                rex.makeLiteral( PolyInteger.of( -1 ) ), rex.makeLiteral( PolyInteger.of( -1 ) ), rex.makeLiteral( "Payments" ),
                rex.makeArray( fieldType, List.of() ), rex.makeLiteral( false ) );
    }


    private static PolyValue evaluate( RexNode expression ) {
        var executable = new RexExecutorImpl( null ).getExecutable( DocProjectionTestSupport.REX, List.of( expression ),
                DocProjectionTestSupport.TYPE_FACTORY.builder().build() );
        return (PolyValue) executable.getFunction().apply( null )[0];
    }

}
