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
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.Adapter;
import org.polypheny.db.catalog.catalogs.RelAdapterCatalog;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.type.PolyType;

class AdapterRestoreTest {

    @Test
    void restoresPhysicalColumnsForEachAllocation() {
        RelAdapterCatalog original = new RelAdapterCatalog( 1 );
        LogicalColumn logical = LogicalColumn.builder().id( 2 ).name( "body" ).tableId( 3 ).type( PolyType.TEXT ).build();
        for ( long id : List.of( 10L, 20L ) ) {
            AllocationTable allocation = new AllocationTable( id, 4, id + 1, logical.tableId, 5, original.adapterId );
            PhysicalColumn column = new PhysicalColumn( "body_" + id, logical.tableId, id, original.adapterId, 0, logical );
            original.addColumn( column );
            original.addPhysical( allocation, new PhysicalTable( id + 2, id, logical.tableId, "t_" + id, List.of( column ), allocation.namespaceId, "public", List.of(), original.adapterId ) );
        }

        RelAdapterCatalog restored = new RelAdapterCatalog( original.adapterId );
        Adapter<?> adapter = mock( Adapter.class );
        doReturn( restored ).when( adapter ).getAdapterCatalog();
        original.createRestoreSnapshot().activate( adapter, null );

        for ( long allocId : original.allocations.keySet() ) {
            assertEquals( original.getColumns( allocId ), restored.getColumns( allocId ) );
            assertEquals( original.getColumn( logical.id, allocId ), restored.getColumn( logical.id, allocId ) );
        }
    }

}
