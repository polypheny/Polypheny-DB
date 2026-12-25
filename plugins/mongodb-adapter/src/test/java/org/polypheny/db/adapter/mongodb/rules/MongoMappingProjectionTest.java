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

package org.polypheny.db.adapter.mongodb.rules;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.mongodb.MongoAlg;
import org.polypheny.db.algebra.AbstractAlgNode;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.enumerable.EnumerableCalc;
import org.polypheny.db.algebra.enumerable.EnumerableConvention;
import org.polypheny.db.algebra.enumerable.document.DocumentFilterToCalcRule;
import org.polypheny.db.algebra.enumerable.document.DocumentProjectToCalcRule;
import org.polypheny.db.algebra.logical.document.LogicalDocumentFilter;
import org.polypheny.db.algebra.logical.document.LogicalDocumentMappingTransform;
import org.polypheny.db.catalog.mapping.binding.DocumentMappingBinding;
import org.polypheny.db.algebra.mapping.expression.DocumentMappingExpressionBuilder;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingNotEmptyOperator;
import org.polypheny.db.algebra.mapping.DocumentFieldMappingTransformationResult;
import org.polypheny.db.algebra.mapping.DocProjectionTestSupport;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.rules.MappingTransformRule;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class MongoMappingProjectionTest {

    @BeforeAll
    static void initializeHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        DocProjectionTestSupport.ensureCodegenLanguages();
    }


    @Test
    void keepsMappingExpressionsInTheEnumerableProjection() {
        var factory = new JavaTypeFactoryImpl();
        var rex = new RexBuilder( factory );
        var input = factory.builder().add( -1L, "doc", null, factory.createPolyType( PolyType.DOCUMENT ) ).build();
        var rule = new DocumentConvertFieldMappingRule( List.of( "x" ), List.of( "y" ), PolyType.INTEGER, null, null, null, false );
        var mapping = new SchemaMapping( 1, "Mapping", MappingKind.PHYSICAL_TO_LOGICAL, null, 2, DataModel.DOCUMENT, DataModel.DOCUMENT, List.of( rule ), 3L, Map.of(), true );
        var context = new DocumentMappingExpressionBuilder( mapping, input, rex );
        for ( var expression : List.of( context.readSourceField( rule.sourcePath() ),
                context.readSourceField( List.of( "persons", "*", "addresses" ) ),
                context.copy( new DocumentCopyFieldMappingRule( rule.sourcePath(), rule.targetPath(), PolyString.of( "missing" ) ) ), context.convert( rule ),
                context.project( List.of( new DocumentFieldMappingTransformationResult( context.convert( rule ), rule.targetPath(), List.of( rule.sourcePath() ) ) ) ) ) ) {
            var visitor = new MongoRules.MongoExcludeVisitor();
            expression.accept( visitor );
            assertTrue( visitor.isContainsIncompatible(), expression.toString() );
        }
        var visitor = new MongoRules.MongoExcludeVisitor();
        rex.makeInputRef( input.getFields().get( 0 ).getType(), 0 ).accept( visitor );
        assertFalse( visitor.isContainsIncompatible() );
    }


    @Test
    void allowsOnlyCompletedDocumentPredicatesInFilters() {
        var input = input();
        var rex = input.getCluster().getRexBuilder();
        var type = rex.getTypeFactory().createPolyType( PolyType.DOCUMENT );
        var filterRule = Arrays.stream( MongoRules.RULES )
                .filter( rule -> rule.getOperand().getMatchedClass() == LogicalDocumentFilter.class ).findFirst().orElseThrow();
        for ( int index : List.of( 0, 1 ) ) {
            var condition = rex.makeCall( DocumentMappingNotEmptyOperator.INSTANCE, rex.makeInputRef( type, index ) );
            var visitor = new MongoRules.MongoExcludeVisitor();
            condition.accept( visitor );
            assertTrue( visitor.isContainsIncompatible() );
            var filter = new LogicalDocumentFilter( input.getCluster(), input.getCluster().traitSetOf( Convention.NONE ), input, condition );
            assertEquals( index == 0, filterRule.getOperand().matches( filter ) );
        }
    }


    @Test
    void preservesPushdownForOrdinaryDocumentNullChecks() {
        var input = input();
        var operator = new LangFunctionOperator( "IS NULL", Kind.IS_NULL, PolyType.BOOLEAN );
        operator.setOperatorName( OperatorName.IS_NULL );
        var rex = input.getCluster().getRexBuilder();
        var condition = rex.makeCall( operator, rex.makeInputRef( input.getTupleType().getFields().get( 0 ).getType(), 0 ) );
        var filter = new LogicalDocumentFilter( input.getCluster(), input.getCluster().traitSetOf( Convention.NONE ), input, condition );
        assertInstanceOf( MongoFilter.class, optimize( filter, MongoAlg.CONVENTION ) );
    }


    @Test
    void pushesTheUncheckedIdentityMappingFilterIntoMongo() {
        var input = input();
        var mapping = mapping( List.of( new DocumentCopyEntireMappingRule() ), false );
        var expanded = assertInstanceOf( LogicalDocumentFilter.class, MappingTransformRule.DOC_INSTANCE.apply(
                LogicalDocumentMappingTransform.create( input, mapping, new DocumentMappingBinding( 3, 2, 4, 5 ) ) ) );
        var logical = new LogicalDocumentFilter( input.getCluster(), input.getCluster().traitSetOf( Convention.NONE ), input, expanded.condition );
        var pushed = assertInstanceOf( MongoFilter.class, optimize( logical, MongoAlg.CONVENTION ) );
        assertSame( input, pushed.getInput() );
        var implementor = new MongoAlg.Implementor();
        pushed.implement( implementor );
        assertEquals( List.of( nonEmptyMatch() ), stages( implementor ) );
        assertTrue( implementor.physicalMapper.isEmpty() );
    }


    @Test
    void leavesCheckedIdentityMappingsUnfiltered() {
        var input = input();
        var mapping = mapping( List.of( new DocumentCopyEntireMappingRule() ), true );
        assertSame( input, MappingTransformRule.DOC_INSTANCE.apply(
                LogicalDocumentMappingTransform.create( input, mapping, new DocumentMappingBinding( 3, 2, 4, 5 ) ) ) );
    }


    @Test
    void placesTheNativeMatchAfterTheFinalMongoProjection() {
        var input = input();
        var project = new MongoDocumentProject( input.getCluster(), input.getTraitSet(), input, Map.of(), List.of( "_id" ), Map.of() );
        var filter = new MongoFilter( input.getCluster(), input.getTraitSet(), project, notEmpty( input ) );
        var implementor = new MongoAlg.Implementor();
        filter.implement( implementor );
        assertEquals( List.of( BsonDocument.parse( "{ '$project': { '_id': 0 } }" ), nonEmptyMatch() ), stages( implementor ) );
    }


    @Test
    void rejectsOtherFunctionsWithoutATranslation() {
        var input = input();
        var condition = booleanCall( input, Kind.OTHER_FUNCTION, List.of() );
        var filter = new MongoFilter( input.getCluster(), input.getTraitSet(), input, condition );
        var error = assertThrows( AssertionError.class, () -> filter.implement( new MongoAlg.Implementor() ) );
        assertEquals( "cannot translate " + condition, error.getMessage() );
    }


    @Test
    void combinesTheNativePredicateWithConjunctionDisjunctionAndNegation() {
        var input = input();
        var condition = notEmpty( input );
        var empty = booleanCall( input, Kind.NOT, List.of( condition ) );
        var nonEmpty = nonEmptyMatch().getDocument( "$match" );
        var emptyMatch = BsonDocument.parse( "{ '$expr': { '$eq': [ { '$size': { '$objectToArray': '$$ROOT' } }, 0 ] } }" );
        var negated = new MongoAlg.Implementor();
        new MongoFilter( input.getCluster(), input.getTraitSet(), input, empty ).implement( negated );
        assertEquals( List.of( new BsonDocument( "$match", emptyMatch ) ), stages( negated ) );
        for ( Kind kind : List.of( Kind.AND, Kind.OR ) ) {
            var implementor = new MongoAlg.Implementor();
            new MongoFilter( input.getCluster(), input.getTraitSet(), input, booleanCall( input, kind, List.of( condition, empty ) ) ).implement( implementor );
            var expected = new BsonDocument( "$match", new BsonDocument( kind == Kind.AND ? "$and" : "$or", new BsonArray( List.of( nonEmpty, emptyMatch ) ) ) );
            assertEquals( List.of( expected ), stages( implementor ) );
        }
    }


    @Test
    void keepsFilteringAfterLocalConstantsAndDefaultsInBothModes() {
        var fields = List.<MappingRule>of(
                new DocumentCopyFieldMappingRule( List.of( "name" ), List.of( "name" ), PolyString.of( "missing" ) ),
                new DocumentConvertFieldMappingRule( List.of( "count" ), List.of( "count" ), PolyType.INTEGER, null, null, PolyString.of( "failed" ), false ),
                new DocumentConstantMappingRule( List.of( "system" ), PolyString.of( "CRM" ) ) );
        for ( boolean entireDocument : List.of( true, false ) ) {
            var input = input();
            var rules = new ArrayList<MappingRule>();
            if ( entireDocument ) {
                rules.add( new DocumentCopyEntireMappingRule() );
            }
            rules.addAll( fields );
            var expanded = MappingTransformRule.DOC_INSTANCE.apply( LogicalDocumentMappingTransform.create(
                    input, mapping( rules, false ), new DocumentMappingBinding( 3, 2, 4, 5 ) ) );
            var filter = assertInstanceOf( EnumerableCalc.class, optimize( expanded, EnumerableConvention.INSTANCE ) );
            assertNotNull( filter.getProgram().getCondition() );
            var project = assertInstanceOf( EnumerableCalc.class, filter.getInput() );
            assertInstanceOf( MongoToEnumerableConverter.class, project.getInput() );
        }
    }


    private static MongoInput input() {
        var planner = new VolcanoPlanner();
        planner.addAlgTraitDef( ConventionTraitDef.INSTANCE );
        planner.addAlgTraitDef( ModelTraitDef.INSTANCE );
        for ( var rule : MongoRules.RULES ) {
            planner.addRule( rule );
        }
        planner.addRule( DocumentFilterToCalcRule.INSTANCE );
        planner.addRule( DocumentProjectToCalcRule.INSTANCE );
        return new MongoInput( AlgCluster.createDocument( planner, new RexBuilder( new JavaTypeFactoryImpl() ), null ) );
    }


    private static AlgNode optimize( AlgNode node, Convention convention ) {
        var planner = node.getCluster().getPlanner();
        planner.setRoot( planner.changeTraits( node, node.getTraitSet().replace( convention ) ) );
        return planner.findBestExp();
    }


    private static SchemaMapping mapping( List<MappingRule> rules, boolean includeEmptyDocuments ) {
        return new SchemaMapping( 1, "Mapping", MappingKind.PHYSICAL_TO_LOGICAL, null, 2, DataModel.DOCUMENT, DataModel.DOCUMENT,
                rules, 3L, Map.of(), includeEmptyDocuments );
    }


    private static RexNode notEmpty( AlgNode input ) {
        var rex = input.getCluster().getRexBuilder();
        return rex.makeCall( DocumentMappingNotEmptyOperator.INSTANCE, rex.makeInputRef( input.getTupleType().getFields().get( 0 ).getType(), 0 ) );
    }


    private static RexCall booleanCall( AlgNode input, Kind kind, List<RexNode> operands ) {
        return new RexCall( input.getCluster().getTypeFactory().createPolyType( PolyType.BOOLEAN ),
                new LangFunctionOperator( kind.name(), kind, PolyType.BOOLEAN ), operands );
    }


    private static BsonDocument nonEmptyMatch() {
        return BsonDocument.parse( "{ '$match': { '$expr': { '$gt': [ { '$size': { '$objectToArray': '$$ROOT' } }, 0 ] } } }" );
    }


    private static List<BsonDocument> stages( MongoAlg.Implementor implementor ) {
        return implementor.list.stream().map( stage -> BsonDocument.parse( stage.right ) ).toList();
    }


    private static final class MongoInput extends AbstractAlgNode implements MongoAlg {

        private MongoInput( AlgCluster cluster ) {
            super( cluster, cluster.traitSetOf( MongoAlg.CONVENTION ) );
        }


        @Override
        protected AlgDataType deriveRowType() {
            return DocumentType.ofId();
        }


        @Override
        public String algCompareString() {
            return getClass().getSimpleName();
        }


        @Override
        public boolean containsEntity() {
            // Represent a physical scan so the Mongo-to-enumerable conversion is available.
            return true;
        }


        @Override
        public void implement( Implementor implementor ) {
        }

    }

}
