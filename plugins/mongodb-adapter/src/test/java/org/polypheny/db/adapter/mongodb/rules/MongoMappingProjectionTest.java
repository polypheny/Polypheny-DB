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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.mapping.DocumentMappingExpressionBuilder;
import org.polypheny.db.algebra.mapping.DocumentFieldMappingTransformationResult;
import org.polypheny.db.algebra.mapping.DocProjectionTestSupport;
import org.polypheny.db.catalog.entity.mapping.SchemaMapping;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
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
        var mapping = new SchemaMapping( 1, "Mapping", MappingKind.PHYSICAL_TO_LOGICAL, null, 2, DataModel.DOCUMENT, DataModel.DOCUMENT, List.of( rule ), 3L );
        var context = new DocumentMappingExpressionBuilder( mapping, input, rex );
        for ( var expression : List.of( context.readSourceField( rule.sourcePath() ),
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

}
