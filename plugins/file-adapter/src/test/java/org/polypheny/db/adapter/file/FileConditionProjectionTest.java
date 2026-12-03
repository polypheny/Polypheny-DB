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

package org.polypheny.db.adapter.file;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.file.FileAlg.FileImplementor;
import org.polypheny.db.adapter.file.Value.InputValue;
import org.polypheny.db.adapter.file.Value.LiteralValue;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

class FileConditionProjectionTest {

    @BeforeAll
    static void initializePolypheny() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void projectionUsesFileColumnOrderAndPreservesRepeatedNames() {
        List<PhysicalColumn> columns = new ArrayList<>();
        for ( int i = 0; i < 5; i++ ) {
            String name = "c" + i;
            columns.add( new PhysicalColumn( 1231 - i * 19, name, name, 1, 1, 1, i, PolyType.INTEGER,
                    null, null, null, null, null, true, true, null, null ) );
        }
        PhysicalTable table = new PhysicalTable( 1, 1, 1, "t", columns, 1, "s", List.of(), 1 );
        FileSchema schema = (FileSchema) Proxy.newProxyInstance( FileSchema.class.getClassLoader(), new Class<?>[]{ FileSchema.class },
                ( self, method, args ) -> null );
        FileTranslatableEntity entity = new FileTranslatableEntity( schema, table, List.of() );
        List<String> fileOrder = List.copyOf( entity.getColumnIdNames().values() );
        FileImplementor implementor = new FileImplementor();
        assertNull( implementor.getProjectionMapping() );
        implementor.setFileTable( entity );
        assertNull( implementor.getProjectionMapping() );
        implementor.project( List.of( "t.c3", "c0", "db.t.c3" ), null );
        Value[] mapping = implementor.getProjectionMapping();
        assertEquals( 3, mapping.length );
        for ( int i = 0; i < mapping.length; i++ ) {
            assertEquals( i, mapping[i].getColumnReference() );
            assertEquals( fileOrder.indexOf( i == 1 ? "c0" : "c3" ), ((InputValue) mapping[i]).getIndex() );
        }
        implementor.project( List.of( "db.t.c0" ), null );
        assertEquals( fileOrder.indexOf( "c0" ), ((InputValue) implementor.getProjectionMapping()[0]).getIndex() );
        implementor.project( List.of( "missing" ), null );
        assertThrows( GenericRuntimeException.class, implementor::getProjectionMapping );
        implementor.project( List.of( "c1", "t.missing" ), null );
        assertThrows( GenericRuntimeException.class, implementor::getProjectionMapping );
        LiteralValue explicit = new LiteralValue( 0, PolyInteger.ZERO );
        implementor.project( List.of(), List.of( explicit ) );
        assertSame( explicit, implementor.getProjectionMapping()[0] );
    }


    @Test
    void rowConditionsPreserveNullsShortCircuitingAndOperandOrder() {
        InputValue first = new InputValue( 0, 0 );
        Condition isNull = new Condition( Kind.IS_NULL, List.of(), List.of( first ) );
        assertTrue( isNull.matches( Collections.singletonList( null ), List.of(), null ) );
        assertTrue( isNull.matches( List.of( PolyNull.NULL ), List.of(), null ) );
        assertFalse( isNull.matches( List.of( PolyInteger.of( 9 ) ), List.of(), null ) );
        Condition lessThan = new Condition( Kind.LESS_THAN, List.of(), List.of( first, new InputValue( 1, 1 ) ) );
        assertTrue( lessThan.matches( List.of( PolyInteger.of( 8 ), PolyInteger.of( 9 ) ), List.of(), null ) );
        assertFalse( lessThan.matches( List.of( PolyInteger.of( 9 ), PolyInteger.of( 8 ) ), List.of(), null ) );
        Condition or = new Condition( Kind.OR, List.of( isNull, lessThan ), List.of() );
        assertTrue( or.matches( List.of( PolyNull.NULL ), List.of(), null ) );
    }

}
