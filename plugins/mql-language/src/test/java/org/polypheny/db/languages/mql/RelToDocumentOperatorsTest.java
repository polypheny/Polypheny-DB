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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentConstructOperator;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentConvertOperator;
import org.polypheny.db.algebra.mapping.operator.RelToDocumentCopyOperator;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.languages.MongoLanguagePlugin;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.Litmus;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class RelToDocumentOperatorsTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
        if ( !QueryLanguage.containsLanguage( "mongo" ) ) {
            MongoLanguagePlugin.startup();
        } else if ( !MongoLanguagePlugin.isInit() ) {
            MongoLanguagePlugin.registerOperators();
        }
    }


    @Test
    void registersInternalOperatorsInTheGeneralRegistry() {
        assertSame( RelToDocumentConstructOperator.INSTANCE, OperatorRegistry.get( OperatorName.REL_TO_DOCUMENT_CONSTRUCT ) );
        assertSame( RelToDocumentConvertOperator.INSTANCE, OperatorRegistry.get( OperatorName.REL_TO_DOCUMENT_CONVERT ) );
        assertSame( RelToDocumentCopyOperator.INSTANCE, OperatorRegistry.get( OperatorName.REL_TO_DOCUMENT_COPY ) );
        var mongo = QueryLanguage.from( "mongo" );
        assertNull( OperatorRegistry.get( mongo, OperatorName.REL_TO_DOCUMENT_CONSTRUCT ) );
        assertNull( OperatorRegistry.get( mongo, OperatorName.REL_TO_DOCUMENT_CONVERT ) );
        assertNull( OperatorRegistry.get( mongo, OperatorName.REL_TO_DOCUMENT_COPY ) );
    }


    @Test
    void validatesConstructionAndConversionContracts() {
        for ( int count = 0; count <= 12; count++ ) {
            assertEquals( count >= 1, RelToDocumentConstructOperator.INSTANCE.validRexOperands( count, Litmus.IGNORE ) );
            assertEquals( count == 10, RelToDocumentConvertOperator.INSTANCE.validRexOperands( count, Litmus.IGNORE ) );
            assertEquals( count == 2, RelToDocumentCopyOperator.INSTANCE.validRexOperands( count, Litmus.IGNORE ) );
        }
        var factory = new JavaTypeFactoryImpl();
        assertEquals( PolyType.DOCUMENT, RelToDocumentConstructOperator.INSTANCE.inferReturnType( factory, List.of() ).getPolyType() );
        assertEquals( PolyType.ANY, RelToDocumentConvertOperator.INSTANCE.inferReturnType( factory, List.of() ).getPolyType() );
        assertEquals( PolyType.ANY, RelToDocumentCopyOperator.INSTANCE.inferReturnType( factory, List.of() ).getPolyType() );
    }

}

