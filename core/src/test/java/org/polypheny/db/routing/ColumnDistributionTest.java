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

package org.polypheny.db.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.polypheny.db.catalog.entity.allocation.AllocationColumn;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.logistic.PlacementType;
import org.polypheny.db.routing.ColumnDistribution.FullPartition;
import org.polypheny.db.routing.ColumnDistribution.PartialPartition;

class ColumnDistributionTest {

    @Test
    void orderedColumnsKeepFirstPlacementForSharedIds() {
        AllocationColumn first = new AllocationColumn( 1, 10, 20, Long.MAX_VALUE, PlacementType.MANUAL, 1, 3 );
        AllocationColumn shared = new AllocationColumn( 1, 11, 20, Long.MAX_VALUE, PlacementType.MANUAL, 1, 4 );
        AllocationColumn earlier = new AllocationColumn( 1, 11, 20, 2, PlacementType.MANUAL, 2, 4 );
        PartialPartition left = new PartialPartition( new AllocationTable( 100, 10, 30, 20, 1, 3 ), List.of( first ) );
        PartialPartition right = new PartialPartition( new AllocationTable( 101, 11, 30, 20, 1, 4 ), List.of( shared, earlier ) );
        FullPartition partition = new FullPartition( 30, List.of( left, right ) );

        List<AllocationColumn> columns = partition.getOrderedColumns();
        assertEquals( 2, columns.size() );
        assertSame( earlier, columns.get( 0 ) );
        assertSame( first, columns.get( 1 ) );
        columns.clear();
        assertEquals( 2, partition.getOrderedColumns().size() );
        assertEquals( List.of(), new FullPartition( 30, List.of() ).getOrderedColumns() );
    }

}
