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

package org.polypheny.db.type;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class DocumentConversionsTest {

    @BeforeAll
    static void initialize() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void acceptsScalarTextSourcesAndRejectsStructuredInputs() {
        var factory = new JavaTypeFactoryImpl();
        var text = factory.createPolyType( PolyType.VARCHAR, 255 );
        assertTrue( DocumentConversions.supports( text ) );
        assertTrue( DocumentConversions.supports( factory.createPolyType( PolyType.JSON ) ) );
        assertFalse( DocumentConversions.supports( factory.createPolyType( PolyType.INTEGER ) ) );
        assertFalse( DocumentConversions.supports( factory.createArrayType( text, -1 ) ) );
        assertFalse( DocumentConversions.supports( factory.builder().add( 1L, "value", null, text ).build() ) );
    }


    @Test
    void preservesNullsAndRejectsNonTextValuesWithoutMappingContext() {
        assertSame( PolyNull.NULL, DocumentConversions.convert( null, PolyType.VARCHAR ) );
        assertSame( PolyNull.NULL, DocumentConversions.convert( PolyNull.NULL, PolyType.VARCHAR ) );
        assertThrows( IllegalArgumentException.class, () -> DocumentConversions.convert( PolyInteger.of( 1 ), PolyType.INTEGER ) );
    }

}
