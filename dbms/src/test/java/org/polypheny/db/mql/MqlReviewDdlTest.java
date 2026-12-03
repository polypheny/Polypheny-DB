/*
 * Copyright 2019-2026 The Polypheny Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.polypheny.db.mql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.util.Arrays;
import java.util.List;
import kong.unirest.HttpRequest;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper.MongoConnection;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.webui.HttpServer;
import org.polypheny.db.webui.models.results.DocResult;


@Tag("adapter")
public class MqlReviewDdlTest extends MqlTestTemplate {

    @Test
    void renameReplacesTheTargetAndPreservesTheSourceDocuments() {
        insert( "{_id:'source',value:1}", "renamesource" );
        insert( "{_id:'target',value:2}", "renametarget" );

        assertThrows( RuntimeException.class, () -> execute( "db.renamesource.renameCollection('renametarget',false)" ) );
        assertThrows( RuntimeException.class, () -> execute( "db.renamesource.renameCollection('renamesource',true)" ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'source',value:1}" ) ), documents( execute( "db.renamesource.find({})" ) ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'target',value:2}" ) ), documents( execute( "db.renametarget.find({})" ) ) );

        execute( "db.renamesource.renameCollection('renametarget',true)" );
        assertFalse( collectionExists( namespace, "renamesource" ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'source',value:1}" ) ), documents( execute( "db.renametarget.find({})" ) ) );
    }


    @Test
    void renameCreatesAFreeTargetWithDropTargetEnabled() {
        insert( "{_id:'source',value:1}", "renamefree" );

        execute( "db.renamefree.renameCollection('renamenew',true)" );

        assertFalse( collectionExists( namespace, "renamefree" ) );
        assertEquals( List.of( BsonDocument.parse( "{_id:'source',value:1}" ) ), documents( execute( "db.renamenew.find({})" ) ) );
    }


    @Test
    void implicitCollectionCreationUsesTheNamespaceSelectedInTheBatch() throws JsonProcessingException {
        String targetNamespace = "mqlreviewnamespace";
        try {
            executeBatch( """
                    use mqlreviewnamespace;
                    db.namespaceorder.insert({_id:'target'});
                    test.explicitorder.insert({_id:'explicit'});
                    """, namespace );

            assertFalse( collectionExists( namespace, "namespaceorder" ) );
            assertFalse( collectionExists( targetNamespace, "explicitorder" ) );
            assertEquals( List.of( BsonDocument.parse( "{_id:'target'}" ) ),
                    documents( execute( "db.namespaceorder.find({})", targetNamespace ) ) );
            assertEquals( List.of( BsonDocument.parse( "{_id:'explicit'}" ) ),
                    documents( execute( "db.explicitorder.find({})", namespace ) ) );
        } finally {
            if ( Catalog.snapshot().getNamespace( targetNamespace ).isPresent() ) {
                dropDatabase( targetNamespace );
            }
        }
    }


    @Test
    void readsAndWritesRunBeforeAnInterveningDrop() throws JsonProcessingException {
        List<DocResult> results = executeBatch( """
                db.batchorder.insert({_id:'before'});
                db.batchorder.find({});
                db.batchorder.drop();
                db.batchorder.insert({_id:'after'});
                db.batchorder.find({});
                """, namespace );

        List<List<BsonDocument>> reads = results.stream()
                .filter( result -> "db.batchorder.find({})".equals( result.getQuery() ) )
                .map( MqlReviewDdlTest::documents )
                .toList();
        assertEquals( List.of( List.of( BsonDocument.parse( "{_id:'before'}" ) ), List.of( BsonDocument.parse( "{_id:'after'}" ) ) ), reads );
        assertEquals( List.of( BsonDocument.parse( "{_id:'after'}" ) ), documents( execute( "db.batchorder.find({})" ) ) );
    }


    private static boolean collectionExists( String namespace, String collection ) {
        Snapshot snapshot = Catalog.snapshot();
        return snapshot.getNamespace( namespace )
                .flatMap( logical -> snapshot.doc().getCollection( logical.id, collection ) )
                .isPresent();
    }


    private static List<DocResult> executeBatch( String query, String namespace ) throws JsonProcessingException {
        HttpRequest<?> request = MongoConnection.buildQuery( MongoConnection.MONGO_PREFIX, query, namespace );
        request.basicAuth( "pa", "" );
        request.routeParam( "protocol", "http" );
        request.routeParam( "host", "127.0.0.1" );
        request.routeParam( "port", "13137" );
        List<DocResult> results = Arrays.asList( HttpServer.mapper.readValue( request.asString().getBody(), DocResult[].class ) );
        results.forEach( result -> assertNull( result.getError(), () -> result.getQuery() + " failed" ) );
        return results;
    }


    private static List<BsonDocument> documents( DocResult result ) {
        assertNotNull( result.getData() );
        return Arrays.stream( result.getData() ).map( BsonDocument::parse ).toList();
    }

}
