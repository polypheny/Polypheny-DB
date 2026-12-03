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

package org.polypheny.db.monitoring.statistics;


import com.fasterxml.jackson.annotation.JsonAutoDetect;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.snapshot.Snapshot;


/**
 * Stores the available statistic data of a specific table.
 */
@Getter
@JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
public class StatisticTable {

    private String table;

    private final long tableId;

    @Setter
    private volatile TableCalls calls;

    private DataModel dataModel;

    private final List<Integer> availableAdapters = new ArrayList<>();

    private EntityType entityType;

    private volatile long numberOfRows;

    @Setter
    private List<AlphabeticStatisticColumn> alphabeticColumn;

    @Setter
    private List<NumericalStatisticColumn> numericalColumn;

    @Setter
    private List<TemporalStatisticColumn> temporalColumn;


    public StatisticTable( Long tableId ) {
        this.tableId = tableId;

        Snapshot snapshot = Catalog.snapshot();
        if ( snapshot.getLogicalEntity( tableId ).isPresent() ) {
            LogicalTable catalogTable = snapshot.getLogicalEntity( tableId ).flatMap( e -> e.unwrap( LogicalTable.class ) ).orElseThrow();
            this.table = catalogTable.name;
            this.dataModel = catalogTable.dataModel;
            this.entityType = catalogTable.entityType;
        }
        calls = new TableCalls( tableId, 0, 0, 0, 0 );

        this.numberOfRows = 0;
        alphabeticColumn = new ArrayList<>();
        numericalColumn = new ArrayList<>();
        temporalColumn = new ArrayList<>();
    }


    public void setNumberOfRows( long rows ) {
        this.numberOfRows = Math.max( rows, 0 );
    }


    public void updateTableName( String tableName ) {
        this.table = tableName;
    }

}
