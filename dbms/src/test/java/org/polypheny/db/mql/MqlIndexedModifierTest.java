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

package org.polypheny.db.mql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.bson.BsonDocument;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("adapter")
public class MqlIndexedModifierTest extends MqlTestTemplate {

    @Test
    void modifiersReadTheExistingValueAtEachArrayPosition() {
        insert( "{_id:'a',items:[{x:5,seen:[1]},{x:5},{x:5},{x:6}]}" );

        assertEquals( 1, execute( """
                db.test.updateOne({_id:'a'},{
                  $inc:{'items.0.x':2},
                  $min:{'items.1.x':9},
                  $max:{'items.2.x':2},
                  $mul:{'items.3.x':3},
                  $addToSet:{'items.0.seen':{$each:[1,3]}}
                })
                """ ).getAffectedTuples() );

        assertDocument( "{_id:'a',items:[{x:7,seen:[1,3]},{x:5},{x:5},{x:18}]}" );
    }


    @Test
    void leadingZerosAddressArrayPositionsAndPreserveObjectKeys() {
        insert( "{_id:'a',items:[{x:5}],object:{'0':1,'00':4}}" );

        assertEquals( 1, execute( """
                db.test.updateOne({_id:'a'},{$inc:{'items.00.x':2,'object.00':3},$set:{n:1}})
                """ ).getAffectedTuples() );

        assertDocument( "{_id:'a',items:[{x:7}],object:{'0':1,'00':7},n:1}" );
    }


    @Test
    void multiplyInitializesMissingFieldsWithTheOperandNumericType() {
        insert( "{_id:'a',existing:null}" );
        assertEquals( 1, execute( """
                db.test.updateOne({_id:'a'},{$mul:{i:3,l:{$numberLong:'3'},d:1.5,s:{$numberDecimal:'2.5'}}})
                """ ).getAffectedTuples() );

        String[] data = execute( """
                db.test.find({i:{$type:'int'},l:{$type:'long'},d:{$type:'double'},s:{$type:'decimal'}})
                """ ).getData();
        assertEquals( 1, data.length );
        BsonDocument document = BsonDocument.parse( data[0] );
        for ( String field : new String[]{ "i", "l", "d", "s" } ) {
            assertEquals( 0.0, document.getNumber( field ).doubleValue() );
        }
        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$mul:{existing:2}})" ) );
    }


    @Test
    void emptyModifiersDoNotWriteOrReportAffectedDocuments() {
        insert( "{_id:'a',n:3}" );
        assertEquals( 0, execute( "db.test.updateOne({_id:'a'},{$set:{}})" ).getAffectedTuples() );
        assertEquals( 0, execute( "db.test.updateMany({},{$unset:{},$mul:{}})" ).getAffectedTuples() );
        assertDocument( "{_id:'a',n:3}" );
    }


    private static void assertDocument( String expected ) {
        String[] data = execute( "db.test.find({_id:'a'})" ).getData();
        assertEquals( 1, data.length );
        assertEquals( BsonDocument.parse( expected ), BsonDocument.parse( data[0] ) );
    }

}
