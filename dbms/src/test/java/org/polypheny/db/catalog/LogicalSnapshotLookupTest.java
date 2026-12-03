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

package org.polypheny.db.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.catalogs.LogicalDocumentCatalog;
import org.polypheny.db.catalog.catalogs.LogicalGraphCatalog;
import org.polypheny.db.catalog.entity.logical.LogicalCollection;
import org.polypheny.db.catalog.entity.logical.LogicalGraph;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.Pattern;
import org.polypheny.db.catalog.snapshot.impl.LogicalDocSnapshotImpl;
import org.polypheny.db.catalog.snapshot.impl.LogicalGraphSnapshotImpl;

class LogicalSnapshotLookupTest {

    @Test
    void collectionLookupRespectsCaseNamespaceAndFirstMatch() {
        LogicalCollection first = new LogicalCollection( 13, "İtem", 1, EntityType.ENTITY, true );
        LogicalCollection second = new LogicalCollection( 5, "Item", 1, EntityType.ENTITY, true );
        LogicalCollection strict = new LogicalCollection( 7, "Item", 2, EntityType.ENTITY, true );
        Map<Long, LogicalDocumentCatalog> catalogs = Map.of(
                1L, documentCatalog( 1, false, first, second ),
                2L, documentCatalog( 2, true, strict ) );
        LogicalDocSnapshotImpl snapshot = new LogicalDocSnapshotImpl( catalogs );
        LogicalDocSnapshotImpl copy = new LogicalDocSnapshotImpl( catalogs );
        assertEquals( snapshot, copy );
        assertEquals( snapshot.hashCode(), copy.hashCode() );
        assertSame( first, snapshot.getCollection( 1, "Item" ).orElseThrow() );
        assertSame( first, snapshot.getCollection( 1, "ıTEM" ).orElseThrow() );
        assertSame( strict, snapshot.getCollection( 2, "Item" ).orElseThrow() );
        assertTrue( snapshot.getCollection( 2, "item" ).isEmpty() );
        assertTrue( snapshot.getCollection( 3, "Item" ).isEmpty() );
        assertTrue( snapshot.getCollection( 1, null ).isEmpty() );
    }


    @Test
    void exactDuplicateStillFailsAfterACaseVariant() {
        LogicalDocumentCatalog duplicates = documentCatalog( 1, false,
                new LogicalCollection( 1, "items", 1, EntityType.ENTITY, true ),
                new LogicalCollection( 2, "ITEMS", 1, EntityType.ENTITY, true ),
                new LogicalCollection( 3, "ITEMS", 1, EntityType.ENTITY, true ) );
        assertThrows( GenericRuntimeException.class, () -> new LogicalDocSnapshotImpl( Map.of( 1L, duplicates ) ) );
    }


    private static LogicalDocumentCatalog documentCatalog( long id, boolean sensitive, LogicalCollection... entries ) {
        Map<Long, LogicalCollection> collections = new LinkedHashMap<>();
        for ( LogicalCollection entry : entries ) {
            collections.put( entry.id, entry );
        }
        LogicalDocumentCatalog catalog = mock( LogicalDocumentCatalog.class );
        when( catalog.getLogicalNamespace() ).thenReturn( new LogicalNamespace( id, "ns" + id, DataModel.DOCUMENT, sensitive, false ) );
        when( catalog.getCollections() ).thenReturn( collections );
        return catalog;
    }


    @Test
    void graphInventoryIsImmutableAndIndependentOfCatalogChanges() {
        LogicalGraph first = new LogicalGraph( 1, "First", true, false );
        LogicalGraph second = new LogicalGraph( 2, "Second", true, true );
        Map<Long, LogicalGraph> source = new LinkedHashMap<>( Map.of( 1L, first, 2L, second ) );
        LogicalGraphCatalog catalog = mock( LogicalGraphCatalog.class );
        when( catalog.getGraphs() ).thenReturn( source );
        LogicalGraphSnapshotImpl snapshot = new LogicalGraphSnapshotImpl( Map.of( 1L, catalog, 2L, catalog ) );
        List<LogicalGraph> result = snapshot.getGraphs( null );
        assertEquals( Set.of( first, second ), Set.copyOf( result ) );
        assertThrows( UnsupportedOperationException.class, () -> result.remove( 0 ) );
        source.clear();
        assertEquals( result, snapshot.getGraphs( null ) );
        assertEquals( List.of( first ), snapshot.getGraphs( Pattern.of( "first" ) ) );
    }

}
