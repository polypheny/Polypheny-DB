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
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.type.PolyType;

class AlgDataTypeFactoryStructTest {

    private final JavaTypeFactoryImpl factory = new JavaTypeFactoryImpl();


    @Test
    void fieldAndColumnListsShareTheSameCanonicalType() {
        AlgDataType integer = factory.createPolyType( PolyType.INTEGER );
        AlgDataType nullable = factory.createTypeWithNullability( integer, true );
        AlgDataTypeField a = new AlgDataTypeFieldImpl( null, "struct_a", null, 8, nullable );
        AlgDataTypeField b = new AlgDataTypeFieldImpl( 17L, "struct_b", "physical_b", 4, integer );
        List<AlgDataTypeField> fields = new LinkedList<>( List.of( a, b ) );
        AlgDataType row = factory.createStructType( fields );
        List<Long> ids = Arrays.asList( null, 17L );
        List<String> names = List.of( "struct_a", "struct_b" );
        List<String> physical = Arrays.asList( null, "physical_b" );
        List<AlgDataType> types = List.of( nullable, integer );

        assertSame( row, factory.createStructType( StructKind.FULLY_QUALIFIED, ids, types, names, physical ) );
        assertEquals( 0, row.getFields().get( 0 ).getIndex() );
        assertEquals( 1, row.getFields().get( 1 ).getIndex() );
        assertNull( row.getFields().get( 0 ).getId() );
        assertTrue( row.getFields().get( 0 ).getType().isNullable() );
        fields.set( 1, new AlgDataTypeFieldImpl( 18L, "struct_b", "physical_b", 1, integer ) );
        assertNotSame( row, factory.createStructType( fields ) );
        fields.set( 1, new AlgDataTypeFieldImpl( 17L, "struct_b", "different", 1, integer ) );
        assertNotSame( row, factory.createStructType( fields ) );
        fields.set( 1, b );
        assertSame( row, factory.createStructType( fields ) );
        assertNotSame( row, factory.createStructType( StructKind.PEEK_FIELDS, ids, types, names, physical ) );
    }


    @Test
    void storedKeyDoesNotRetainMutableCallerLists() {
        AlgDataType bool = factory.createPolyType( PolyType.BOOLEAN );
        List<Long> ids = new LinkedList<>( List.of( 32L ) );
        List<String> names = new ArrayList<>( List.of( "struct_mutable" ) );
        List<String> physicalNames = new LinkedList<>( List.of( "physical_initial" ) );
        List<AlgDataType> types = new ArrayList<>( List.of( bool ) );
        AlgDataType row = factory.createStructType( StructKind.FULLY_QUALIFIED, ids, types, names, physicalNames );
        physicalNames.set( 0, "physical_new" );
        ids.clear();
        names.clear();
        types.clear();
        assertSame( row, factory.createStructType( List.of( new AlgDataTypeFieldImpl( 32L, "struct_mutable", "physical_initial", 0, bool ) ) ) );
        assertEquals( "physical_initial", row.getFields().get( 0 ).getPhysicalName() );
    }


    @Test
    void arrayCardinalityAndDimensionBypassTheCache() {
        AlgDataType component = factory.createPolyType( PolyType.BIGINT );
        for ( long[] shape : List.of( new long[]{ 4, -1 }, new long[]{ -1, 2 }, new long[]{ 8, 3 } ) ) {
            AlgDataType array = factory.createArrayType( component, shape[0], shape[1] );
            var fields = List.of( new AlgDataTypeFieldImpl( null, "struct_array", 0, array ) );
            AlgDataType first = factory.createStructType( fields );
            assertSame( array, first.getFields().get( 0 ).getType() );
            assertNotSame( first, factory.createStructType( fields ) );
        }
        var unknown = factory.createArrayType( component, -1, -1 );
        var fields = List.of( new AlgDataTypeFieldImpl( null, "struct_array", 0, unknown ) );
        assertSame( factory.createStructType( fields ), factory.createStructType( fields ) );
    }

}
