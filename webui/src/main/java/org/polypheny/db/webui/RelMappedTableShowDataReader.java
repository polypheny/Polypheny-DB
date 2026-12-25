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

package org.polypheny.db.webui;


import com.fasterxml.jackson.core.JsonProcessingException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.polypheny.db.algebra.logical.relational.LogicalRelMappingTransform;
import org.polypheny.db.algebra.mapping.scan.MappingScanBuilder;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.runtime.Like;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.webui.MappingResultReader.RelationalPage;
import org.polypheny.db.webui.MappingResultReader.RelationalRow;
import org.polypheny.db.webui.models.SortDirection;
import org.polypheny.db.webui.models.requests.UIRequest;


/**
 * Reads a mapped table for Show Data, evaluating conversions outside the strict query plan.
 */
final class RelMappedTableShowDataReader {

    private RelMappedTableShowDataReader() {
    }


    static RelationalPage read( Statement statement, LogicalTable table, UIRequest request, int pageSize ) {
        var transaction = statement.getTransaction();
        statement.getQueryProcessor().lock( transaction );
        var snapshot = transaction.getSnapshot();
        var allocation = snapshot.alloc().getFromLogical( table.id ).stream().findFirst()
                .orElseThrow( () -> MappingError.Missing.previewAllocation( table.id ) );
        var builder = AlgBuilder.create( statement );
        var scans = new MappingScanBuilder( snapshot, () -> AlgBuilder.create( statement, builder.getCluster() ) );
        List<String> fields = allocation.getTupleType().getFieldNames();
        List<Predicate<List<PolyValue>>> filters = filters( fields, request );
        Comparator<RelationalRow> order = order( fields, request );
        long offset = request.noLimit ? 0 : (long) (Math.max( request.currentPage, 1 ) - 1) * pageSize;
        long end = request.noLimit ? Long.MAX_VALUE : offset + pageSize;
        List<RelationalRow> selected = new ArrayList<>();
        PriorityQueue<RelationalRow> sorted = order == null ? null : new PriorityQueue<>( order.reversed() );
        long matches = 0;
        for ( LogicalRelMappingTransform branch : scans.mappedRelBranches( allocation ) ) {
            try ( var reader = MappingResultReader.readRelational( statement, branch, pageSize ) ) {
                for ( var rows = reader.readSourceRows(); !rows.isEmpty(); rows = reader.readSourceRows() ) {
                    for ( var row : rows ) {
                        boolean onPage = matches >= offset && matches < end;
                        if ( !onPage && filters.isEmpty() && sorted == null ) {
                            matches++;
                            continue;
                        }
                        var preview = reader.convert( row, matches );
                        if ( !filters.stream().allMatch( filter -> filter.test( preview.values() ) ) ) {
                            continue;
                        }
                        matches++;
                        if ( sorted != null ) {
                            sorted.add( preview );
                            if ( sorted.size() > end ) {
                                sorted.remove();
                            }
                        } else if ( onPage ) {
                            selected.add( preview );
                        }
                    }
                }
            }
        }
        if ( sorted != null ) {
            selected = sorted.stream().sorted( order ).skip( offset ).toList();
        }
        return MappingResultReader.relationalPage( selected, matches );
    }


    private static List<Predicate<List<PolyValue>>> filters( List<String> fields, UIRequest request ) {
        List<Predicate<List<PolyValue>>> filters = new ArrayList<>();
        if ( request.filter == null ) {
            return filters;
        }
        for ( var entry : request.filter.entrySet() ) {
            int index = fields.indexOf( entry.getKey() );
            String value = entry.getValue();
            if ( index < 0 || value == null || value.isEmpty() ) {
                continue;
            }
            if ( value.startsWith( "[" ) ) {
                final String array;
                try {
                    array = HttpServer.mapper.readTree( value ).toString();
                } catch ( JsonProcessingException e ) {
                    throw MappingError.Validation.arrayFilter( entry.getKey(), e );
                }
                filters.add( row -> !ScalarConversions.isNull( row.get( index ) ) && array.equals( row.get( index ).toJson() ) );
            } else {
                var pattern = Pattern.compile( Like.sqlToRegexLike( value + "%", null ) );
                filters.add( row -> {
                    var cell = row.get( index );
                    return !ScalarConversions.isNull( cell ) && pattern.matcher( cell.isString() ? cell.asString().value : cell.toJson() ).matches();
                } );
            }
        }
        return filters;
    }


    private static Comparator<RelationalRow> order( List<String> fields, UIRequest request ) {
        Comparator<RelationalRow> order = null;
        if ( request.sortState != null ) {
            for ( var entry : request.sortState.entrySet() ) {
                int index = fields.indexOf( entry.getKey() );
                if ( index < 0 || entry.getValue() == null || !entry.getValue().sorting ) {
                    continue;
                }
                Comparator<RelationalRow> field = Comparator.comparing( row -> {
                            var value = row.values().get( index );
                            return ScalarConversions.isNull( value ) ? null : value;
                        },
                        Comparator.nullsLast( Comparator.naturalOrder() ) );
                if ( entry.getValue().direction == SortDirection.DESC ) {
                    field = field.reversed();
                }
                order = order == null ? field : order.thenComparing( field );
            }
        }
        return order == null ? null : order.thenComparingLong( RelationalRow::ordinal );
    }

}
