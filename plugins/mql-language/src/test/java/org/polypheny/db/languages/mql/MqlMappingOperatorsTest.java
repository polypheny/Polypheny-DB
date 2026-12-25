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

package org.polypheny.db.languages.mql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingConvertOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingProjectOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingCopyOperator;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingNotEmptyOperator;
import org.polypheny.db.algebra.mapping.operator.RelMappingConvertOperator;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.languages.MongoLanguagePlugin;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.Litmus;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class MqlMappingOperatorsTest {

    @BeforeAll
    static void initializeHome() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void copyAndConvertRequireTheirCompleteOperandLists() {
        var copy = new DocumentMappingCopyOperator();
        var relational = new RelMappingConvertOperator();
        var document = new DocumentMappingConvertOperator();
        for ( int count = 0; count <= 8; count++ ) {
            assertEquals( count == 3 || count == 4, copy.validRexOperands( count, Litmus.IGNORE ) );
            assertEquals( count == 1, DocumentMappingNotEmptyOperator.INSTANCE.validRexOperands( count, Litmus.IGNORE ) );
            assertEquals( count == 5, relational.validRexOperands( count, Litmus.IGNORE ) );
            assertEquals( count == 8, document.validRexOperands( count, Litmus.IGNORE ) );
        }
        assertThrows( AssertionError.class, () -> copy.validRexOperands( 2, Litmus.THROW ) );
        assertThrows( AssertionError.class, () -> relational.validRexOperands( 6, Litmus.THROW ) );
        assertThrows( AssertionError.class, () -> document.validRexOperands( 4, Litmus.THROW ) );
        var factory = new JavaTypeFactoryImpl();
        for ( var operator : List.of( copy ) ) {
            var type = operator.inferReturnType( factory, List.of() );
            assertEquals( PolyType.ARRAY, type.getPolyType() );
            assertEquals( PolyType.ANY, type.getComponentType().getPolyType() );
        }
    }


    @Test
    void notEmptyUsesItsDedicatedKindAndPreservesFunctionClassification() {
        var operator = DocumentMappingNotEmptyOperator.INSTANCE;
        var factory = new JavaTypeFactoryImpl();
        var rex = new RexBuilder( factory );
        var call = rex.makeCall( operator, rex.makeInputRef( factory.createPolyType( PolyType.DOCUMENT ), 0 ) );
        assertEquals( Kind.DOCUMENT_MAPPING_NOT_EMPTY, operator.getKind() );
        assertEquals( Kind.DOCUMENT_MAPPING_NOT_EMPTY, call.getKind() );
        assertEquals( PolyType.BOOLEAN, call.getType().getPolyType() );
        assertEquals( Kind.OTHER_FUNCTION.belongsTo( Kind.FUNCTION ), call.isA( Kind.FUNCTION ) );
        assertEquals( Kind.OTHER_FUNCTION.belongsTo( Kind.EXPRESSION ), call.isA( Kind.EXPRESSION ) );
    }


    @Test
    void projectAcceptsOptionalFieldValuesAndPreservesTheDocumentType() {
        var project = new DocumentMappingProjectOperator();
        for ( int count = 0; count < 5; count++ ) {
            assertFalse( project.validRexOperands( count, Litmus.IGNORE ) );
        }
        assertTrue( project.validRexOperands( 5, Litmus.THROW ) );
        assertTrue( project.validRexOperands( 100, Litmus.THROW ) );
        assertThrows( AssertionError.class, () -> project.validRexOperands( 4, Litmus.THROW ) );
        var factory = new JavaTypeFactoryImpl();
        var document = factory.createPolyType( PolyType.DOCUMENT );
        assertSame( document, project.inferReturnType( factory, List.of( document ) ) );
    }


    @Test
    void mongoPluginRegistersOnlyDocumentMappingOperatorsInItsLanguageRegistry() {
        if ( !QueryLanguage.containsLanguage( "mongo" ) ) {
            MongoLanguagePlugin.startup();
        } else if ( !MongoLanguagePlugin.isInit() ) {
            MongoLanguagePlugin.registerOperators();
        }
        var mongo = QueryLanguage.from( "mongo" );
        assertSame( DocumentMappingCopyOperator.INSTANCE, OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_COPY ) );
        assertSame( DocumentMappingNotEmptyOperator.INSTANCE, OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_NOT_EMPTY ) );
        assertSame( DocumentMappingConvertOperator.INSTANCE, OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_CONVERT ) );
        assertSame( DocumentMappingProjectOperator.INSTANCE, OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_PROJECT ) );
        assertNull( OperatorRegistry.get( mongo, OperatorName.REL_MAPPING_CONVERT ) );
        for ( var name : List.of( OperatorName.DOCUMENT_MAPPING_COPY, OperatorName.DOCUMENT_MAPPING_CONVERT, OperatorName.DOCUMENT_MAPPING_PROJECT, OperatorName.DOCUMENT_MAPPING_NOT_EMPTY ) ) {
            assertNull( OperatorRegistry.get( name ) );
            assertEquals( name, OperatorRegistry.get( mongo, name ).getOperatorName() );
        }
    }

}
