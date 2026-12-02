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
import org.polypheny.db.algebra.mapping.DocumentMappingConvertOperator;
import org.polypheny.db.algebra.mapping.DocumentMappingProjectOperator;
import org.polypheny.db.algebra.mapping.DocumentMappingReadOperator;
import org.polypheny.db.algebra.mapping.RelMappingConvertOperator;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.languages.MongoLanguagePlugin;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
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
    void readAndConvertRequireTheirCompleteOperandLists() {
        var read = new DocumentMappingReadOperator();
        var relational = new RelMappingConvertOperator();
        var document = new DocumentMappingConvertOperator();
        for ( int count = 0; count <= 8; count++ ) {
            assertEquals( count == 3, read.validRexOperands( count, Litmus.IGNORE ) );
            assertEquals( count == 4, relational.validRexOperands( count, Litmus.IGNORE ) );
            assertEquals( count == 6, document.validRexOperands( count, Litmus.IGNORE ) );
        }
        assertThrows( AssertionError.class, () -> read.validRexOperands( 2, Litmus.THROW ) );
        assertThrows( AssertionError.class, () -> relational.validRexOperands( 6, Litmus.THROW ) );
        assertThrows( AssertionError.class, () -> document.validRexOperands( 4, Litmus.THROW ) );
        var factory = new JavaTypeFactoryImpl();
        for ( var operator : List.of( read ) ) {
            var type = operator.inferReturnType( factory, List.of() );
            assertEquals( PolyType.ARRAY, type.getPolyType() );
            assertEquals( PolyType.ANY, type.getComponentType().getPolyType() );
        }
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
        assertSame( DocumentMappingReadOperator.INSTANCE, OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_READ ) );
        assertSame( DocumentMappingConvertOperator.INSTANCE, OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_CONVERT ) );
        assertSame( DocumentMappingProjectOperator.INSTANCE, OperatorRegistry.get( mongo, OperatorName.DOCUMENT_MAPPING_PROJECT ) );
        assertNull( OperatorRegistry.get( mongo, OperatorName.REL_MAPPING_CONVERT ) );
        for ( var name : List.of( OperatorName.DOCUMENT_MAPPING_READ, OperatorName.DOCUMENT_MAPPING_CONVERT, OperatorName.DOCUMENT_MAPPING_PROJECT ) ) {
            assertNull( OperatorRegistry.get( name ) );
            assertEquals( name, OperatorRegistry.get( mongo, name ).getOperatorName() );
        }
    }

}
