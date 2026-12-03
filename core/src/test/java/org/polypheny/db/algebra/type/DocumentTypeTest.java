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

package org.polypheny.db.algebra.type;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.List;
import org.junit.jupiter.api.Test;

class DocumentTypeTest {

    @Test
    void fieldLookupReflectsEditsAndPreservesFirstMatch() {
        DocumentType fieldType = new DocumentType();
        AlgDataTypeField first = new AlgDataTypeFieldImpl( 7L, "key", 0, fieldType );
        AlgDataTypeField duplicate = new AlgDataTypeFieldImpl( 8L, "key", 1, fieldType );
        DocumentType document = new DocumentType( List.of( first, duplicate ) );
        assertSame( first, document.getField( "key", false, false ) );
        document.getFields().remove( 0 );
        assertSame( duplicate, document.getField( "key", true, true ) );

        AlgDataTypeField uppercase = document.getField( "KEY", false, false );
        assertEquals( "KEY", uppercase.getName() );
        assertEquals( 1, uppercase.getIndex() );
        assertSame( uppercase, document.getField( "KEY", true, true ) );
        assertEquals( List.of( "key", "KEY" ), document.getFieldNames() );
    }

}
