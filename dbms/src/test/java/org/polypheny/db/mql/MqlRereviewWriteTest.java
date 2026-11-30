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

import java.util.List;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.webui.models.results.DocResult;


@Tag("adapter")
public class MqlRereviewWriteTest extends MqlTestTemplate {

    @Test
    public void mixedRenamePreservesDestinationWhenSourceIsMissing() {
        insertMany( List.of(
                "{_id:'missing',n:1,q:7}",
                "{_id:'present',n:1,p:{x:null,keep:2},q:{keep:3}}",
                "{_id:'arraySource',n:1,p:[{x:4}],q:7}" ) );

        execute( "db.test.updateMany({},{$inc:{n:1},$rename:{'p.x':'q.y'}})" );

        assertDocument( "missing", "{_id:'missing',n:2,q:7}" );
        assertDocument( "present", "{_id:'present',n:2,p:{keep:2},q:{keep:3,y:null}}" );
        assertDocument( "arraySource", "{_id:'arraySource',n:2,p:[{x:4}],q:7}" );
    }


    @Test
    public void mixedRenameRejectsScalarDestinationWithoutChangingTheDocument() {
        String original = "{_id:'a',n:1,p:{x:2},q:7}";
        insert( original );

        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'a'},{$inc:{n:1},$rename:{'p.x':'q.y'}})" ) );

        assertDocument( "a", original );
    }


    @Test
    public void mixedUnsetLeavesArrayElementsAndNonDocumentsUntouched() {
        insertMany( List.of(
                "{_id:'array',n:1,q:[{y:2,keep:3}]}",
                "{_id:'object',n:1,q:{y:2,keep:3}}",
                "{_id:'scalar',n:1,q:7}" ) );

        execute( "db.test.updateMany({},{$inc:{n:1},$unset:{'q.y':''}})" );

        assertDocument( "array", "{_id:'array',n:2,q:[{y:2,keep:3}]}" );
        assertDocument( "object", "{_id:'object',n:2,q:{keep:3}}" );
        assertDocument( "scalar", "{_id:'scalar',n:2,q:7}" );
    }


    @Test
    public void mixedSetRejectsScalarParentAndCreatesMissingParent() {
        String scalar = "{_id:'scalar',n:1,q:7}";
        insertMany( List.of( scalar, "{_id:'missing',n:1}" ) );

        assertThrows( RuntimeException.class, () -> execute( "db.test.updateOne({_id:'scalar'},{$inc:{n:1},$set:{'q.y':2}})" ) );
        execute( "db.test.updateOne({_id:'missing'},{$inc:{n:1},$set:{'q.y':2}})" );

        assertDocument( "scalar", scalar );
        assertDocument( "missing", "{_id:'missing',n:2,q:{y:2}}" );
    }


    @Test
    public void addToSetAcceptsNullWithoutDuplicates() {
        insertMany( List.of( "{_id:'existing',n:1,items:[1]}", "{_id:'missing',n:1}" ) );

        execute( "db.test.updateMany({},{$addToSet:{items:null}})" );
        execute( "db.test.updateMany({},{$inc:{n:1},$addToSet:{items:null}})" );

        assertDocument( "existing", "{_id:'existing',n:2,items:[1,null]}" );
        assertDocument( "missing", "{_id:'missing',n:2,items:[null]}" );
    }


    @Test
    public void addFieldsReplacesScalarParentsAndTraversesArrays() {
        insertMany( List.of(
                "{_id:'scalar',a:7}",
                "{_id:'array',a:[{keep:1},7,null,[{keep:2}]]}",
                "{_id:'nested',a:{keep:3}}" ) );

        assertEquals( BsonDocument.parse( "{_id:'scalar',a:{b:2}}" ),
                document( aggregate( "{$match:{_id:'scalar'}}", "{$addFields:{'a.b':2}}" ) ) );
        assertEquals( BsonDocument.parse( "{_id:'array',a:[{keep:1,b:2},{b:2},{b:2},[{keep:2,b:2}]]}" ),
                document( aggregate( "{$match:{_id:'array'}}", "{$addFields:{'a.b':2}}" ) ) );
        assertEquals( BsonDocument.parse( "{_id:'nested',a:{keep:3,b:2}}" ),
                document( aggregate( "{$match:{_id:'nested'}}", "{$addFields:{'a.b':2}}" ) ) );
    }


    private void assertDocument( String id, String expected ) {
        assertEquals( BsonDocument.parse( expected ), document( find( "{_id:'%s'}".formatted( id ), "{}" ) ) );
    }


    private BsonDocument document( DocResult result ) {
        assertEquals( 1, result.getData().length );
        return BsonDocument.parse( result.getData()[0] );
    }

}
