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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.logical.document.LogicalDocumentMappingTransform;
import org.polypheny.db.algebra.rules.MappingTransformRule;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyEntireMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelCopyColumnMappingRule;
import org.polypheny.db.catalog.exceptions.MappingAlgebraException;
import org.polypheny.db.catalog.exceptions.MappingDuplicateException;
import org.polypheny.db.catalog.exceptions.MappingMissingException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class DocumentFieldMappingTransformersTest {

    @BeforeAll
    static void initializeTestHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void rejectsDuplicateRuleTypesAndMissingTransformers() {
        assertThrows( MappingDuplicateException.class, () -> new DocumentFieldMappingTransformers(
                List.of( new DocumentCopyFieldTransformer(), new DocumentCopyFieldTransformer() ) ) );
        var missing = new MappingTransformRule( LogicalDocumentMappingTransform.class,
                new DocumentFieldMappingTransformers( List.of( new DocumentCopyFieldTransformer() ) ) );
        var conversion = new DocumentConvertFieldMappingRule( List.of( "amount" ), List.of( "amount" ), PolyType.INTEGER, null, null );
        assertThrows( MappingMissingException.class, () -> missing.projectDocument( mapping( List.of( conversion ) ), DocProjectionTestSupport.INPUT, DocProjectionTestSupport.REX ) );
        assertThrows( MappingMissingException.class, () -> DocumentFieldMappingTransformers.DEFAULT.requireSupported( new RelCopyColumnMappingRule( 1 ) ) );
    }


    @Test
    void compilesFieldActionsOnceAndReusesThemAcrossDocuments() {
        var compilations = new AtomicInteger();
        var customCopy = copyTransformer( ( rule, context ) -> {
            compilations.incrementAndGet();
            return context.readSourceField( rule.sourcePath() );
        } );
        var transformers = new DocumentFieldMappingTransformers( List.of( customCopy, new DocumentExcludeFieldTransformer() ) );
        var rule = new MappingTransformRule( LogicalDocumentMappingTransform.class, transformers );
        var expression = rule.projectDocument( mapping( List.of( new DocumentCopyEntireMappingRule(), copy(),
                new DocumentExcludeFieldMappingRule( List.of( "internal" ) ) ) ),
                DocProjectionTestSupport.INPUT, DocProjectionTestSupport.REX );
        var plan = DocProjectionTestSupport.compile( expression );
        assertEquals( 1, compilations.get() );
        var source = document( "{\"name\":\"Ada\",\"internal\":true,\"other\":1}" );
        for ( int row = 0; row < 2; row++ ) {
            assertEquals( document( "{\"buyer\":\"Ada\",\"other\":1}" ), plan.transform( source, null ) );
        }
        assertEquals( 1, compilations.get() );
        assertEquals( document( "{\"name\":\"Ada\",\"internal\":true,\"other\":1}" ), source );
    }


    @Test
    void rejectsNullProjectionsAndWrongResultTypes() {
        var context = new DocumentMappingExpressionBuilder( mapping( List.of( copy() ) ), DocProjectionTestSupport.INPUT, DocProjectionTestSupport.REX );
        var nullResult = new DocumentFieldMappingTransformers( List.of( copyTransformer( ( rule, ctx ) -> null ) ) );
        assertThrows( MappingAlgebraException.class, () -> nullResult.transform( copy(), context ) );
        var wrongSource = new DocumentFieldMappingTransformers( List.of( copyTransformer( ( rule, ctx ) -> ctx.getRexBuilder().makeLiteral( "wrong" ) ) ) );
        assertThrows( MappingAlgebraException.class, () -> wrongSource.transform( copy(), context ) );
    }


    private static DocumentFieldMappingTransformer<DocumentCopyFieldMappingRule> copyTransformer(
            BiFunction<DocumentCopyFieldMappingRule, DocumentMappingExpressionBuilder, RexNode> implementation ) {
        return new DocumentFieldMappingTransformer<DocumentCopyFieldMappingRule>() {
            @Override
            public Class<DocumentCopyFieldMappingRule> ruleType() {
                return DocumentCopyFieldMappingRule.class;
            }


            @Override
            public RexNode transform( DocumentCopyFieldMappingRule rule, DocumentMappingExpressionBuilder context ) {
                return implementation.apply( rule, context );
            }
        };
    }


    private static DocumentCopyFieldMappingRule copy() {
        return new DocumentCopyFieldMappingRule( List.of( "name" ), List.of( "buyer" ) );
    }


    private static SchemaMapping mapping( List<MappingRule> rules ) {
        return new SchemaMapping( 1, "Customers", MappingKind.PHYSICAL_TO_LOGICAL, null, 2,
                DataModel.DOCUMENT, DataModel.DOCUMENT, rules, 3L );
    }


    private static PolyDocument document( String json ) {
        return PolyDocument.fromJson( json ).asDocument();
    }

}
