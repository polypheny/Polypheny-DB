/*
 * Copyright 2019-2024 The Polypheny Project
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

import static java.lang.String.format;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.polypheny.db.cypher.CypherTestTemplate.execute;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.catalog.entity.allocation.AllocationPartition;
import org.polypheny.db.catalog.entity.allocation.AllocationPartitionGroup;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.impl.allocation.PolyAllocRelCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.DataPlacementRole;
import org.polypheny.db.catalog.logistic.PartitionType;
import org.polypheny.db.catalog.logistic.PlacementType;
import org.polypheny.db.catalog.snapshot.impl.AllocSnapshotImpl;

public class AllocCatalogTest {

    public static String name = "allocCatalogTest";
    private TestHelper helper;


    @BeforeEach
    public void buildUp() {
        helper = TestHelper.getInstance();
    }


    @AfterEach
    public void tearDown() {
        execute( format( "DROP DATABASE %s IF EXISTS", name ) );
        helper.checkAllTrxClosed();
    }


    @Test
    public void removeGraphAllocPlacementsTest() {
        int initialAllocations = Catalog.snapshot().alloc().getAllocations().size();
        int initialPlacements = Catalog.snapshot().alloc().getPlacements().size();
        int initialPartitions = Catalog.snapshot().alloc().getPartitions().size();

        execute( format( "CREATE DATABASE %s", name ) );

        execute( format( "DROP DATABASE %s", name ) );

        assertAllocationStructure( initialAllocations, initialPlacements, initialPartitions );

    }


    @Test
    public void removeGraphAllocWithDataPlacementsTest() {
        int initialAllocations = Catalog.snapshot().alloc().getAllocations().size();
        int initialPlacements = Catalog.snapshot().alloc().getPlacements().size();
        int initialPartitions = Catalog.snapshot().alloc().getPartitions().size();

        execute( format( "CREATE DATABASE %s", name ) );

        execute( "CREATE (n:TEST {name:\"test\"})", name );

        execute( format( "DROP DATABASE %s", name ) );

        assertAllocationStructure( initialAllocations, initialPlacements, initialPartitions );

    }


    @Test
    public void overwriteGraphTest() {
        int initialAllocations = Catalog.snapshot().alloc().getAllocations().size();
        int initialPlacements = Catalog.snapshot().alloc().getPlacements().size();
        int initialPartitions = Catalog.snapshot().alloc().getPartitions().size();

        execute( format( "CREATE DATABASE %s", name ) );

        execute( format( "CREATE (n:TEST {name:\"test\"})" ), name );

        execute( format( "DROP DATABASE %s", name ) );

        execute( format( "CREATE DATABASE %s", name ) );

        execute( format( "CREATE (n:TEST {name:\"test\"})" ), name );

        execute( format( "DROP DATABASE %s", name ) );

        assertAllocationStructure( initialAllocations, initialPlacements, initialPartitions );

    }


    @Test
    void indexesOnlyKnownPartitionGroupsInSnapshotOrder() {
        LogicalNamespace namespace = new LogicalNamespace( 1L, "test", DataModel.RELATIONAL, false, false );
        PolyAllocRelCatalog catalog = new PolyAllocRelCatalog( namespace );
        for ( long group : List.of( 7L, 8L ) ) {
            catalog.partitionGroups.put( group, new AllocationPartitionGroup( group, "g" + group, 1, 1, 0, false ) );
        }
        for ( long id : List.of( 44L, 19L, 32L ) ) {
            long group = id == 19 ? 99 : 7;
            catalog.partitions.put( id, new AllocationPartition( id, 1, 1, group, PlacementType.MANUAL, "p" + id,
                    DataPlacementRole.UP_TO_DATE, false, List.of(), PartitionType.HASH ) );
        }
        AllocSnapshotImpl snapshot = new AllocSnapshotImpl( Map.of( 1L, catalog ), Map.of() );
        List<AllocationPartition> expected = snapshot.getPartitions().stream().filter( p -> p.groupId == 7 ).toList();
        assertEquals( expected, snapshot.getPartitionsFromGroup( 7 ) );
        assertEquals( List.of(), snapshot.getPartitionsOfGroup().get( 8L ) );
        assertFalse( snapshot.getPartitionsOfGroup().containsKey( 99L ) );
        assertThrows( UnsupportedOperationException.class, () -> snapshot.getPartitionsFromGroup( 7 ).clear() );
    }


    private static void assertAllocationStructure( int initialAllocations, int initialPlacements, int initialPartitions ) {
        assertEquals( initialAllocations, Catalog.snapshot().alloc().getAllocations().size() );
        assertEquals( initialPlacements, Catalog.snapshot().alloc().getPlacements().size() );
        assertEquals( initialPartitions, Catalog.snapshot().alloc().getPartitions().size() );
    }


}
