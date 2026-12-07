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

package org.polypheny.db;

import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.linq4j.function.Function1;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.constant.ResultKind;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory.Builder;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.monitoring.events.MonitoringType;
import org.polypheny.db.monitoring.events.StatementEvent;
import org.polypheny.db.plan.AlgOptUtil;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.prepare.Prepare.PreparedResult;
import org.polypheny.db.processing.QueryProcessorHelpers;
import org.polypheny.db.routing.ExecutionTimeMonitor;
import org.polypheny.db.runtime.Bindable;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Statement.InsertReturning;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;


@Getter
@Slf4j
public class PolyImplementation {

    public final AlgDataType tupleType;
    private final long maxRowCount = -1;
    private final Kind kind;
    private final ResultKind resultKind;
    private Bindable<PolyValue[]> bindable;
    private final DataModel dataModel;
    private final ExecutionTimeMonitor executionTimeMonitor;
    private final Convention resultConvention;
    private List<String> fields;
    private List<List<String>> resultOrigins;
    private List<Boolean> identityFields = List.of();
    private final PreparedResult<PolyValue> preparedResult;
    private final Statement statement;

    @Accessors(fluent = true)
    private final boolean isDDL;
    private Iterator<PolyValue[]> iterator;


    /**
     * {@link PolyImplementation} should serve as a jack-of-all-trades results implementation of the results of a query.
     * It should minimize the needed variables to be instantiated and defer access of more complex information
     * on access e.g. {@link #getFields()}
     *
     * @param tupleType defines the types of the result
     * @param dataModel type of the
     * @param executionTimeMonitor to keep track of different execution times
     * @param preparedResult nullable result, which holds all info from the execution
     * @param kind of initial query, which is used to get type of result e.g. DDL, DQL,...
     * @param statement used statement for this result
     * @param resultConvention the nullable result convention
     */
    public PolyImplementation(
            @Nullable AlgDataType tupleType,
            DataModel dataModel,
            ExecutionTimeMonitor executionTimeMonitor,
            @Nullable PreparedResult<PolyValue> preparedResult,
            Kind kind,
            Statement statement,
            @Nullable Convention resultConvention ) {
        this( tupleType, dataModel, executionTimeMonitor, preparedResult, kind, statement, resultConvention,
                ResultKind.forStatement( kind, dataModel, tupleType ) );
    }


    public PolyImplementation(
            @Nullable AlgDataType tupleType,
            DataModel dataModel,
            ExecutionTimeMonitor executionTimeMonitor,
            @Nullable PreparedResult<PolyValue> preparedResult,
            Kind kind,
            Statement statement,
            @Nullable Convention resultConvention,
            ResultKind resultKind ) {

        this.dataModel = dataModel;
        this.executionTimeMonitor = executionTimeMonitor;
        this.preparedResult = preparedResult;
        this.kind = kind;
        this.resultKind = Objects.requireNonNull( resultKind );
        this.statement = statement;
        this.resultConvention = resultConvention;
        this.isDDL = Kind.DDL.contains( kind );

        if ( this.isDDL ) {
            this.fields = ImmutableList.of();
            Builder builder = statement.getTransaction().getTypeFactory().builder();
            builder.add( "ROWTYPE", null, PolyType.BIGINT );
            this.tupleType = builder.build();
        } else {
            this.tupleType = tupleType;
        }
    }


    /**
     * Executes the INSERT before exposing its projected rows. Mutation and constraint processing
     * still use the ordinary update-count implementation.
     */
    public PolyImplementation withInsertReturning( InsertReturning returning ) {
        PolyImplementation result = new PolyImplementation(
                returning.rowType(), dataModel, executionTimeMonitor, null, kind, statement, resultConvention, ResultKind.ROWS );
        result.resultOrigins = returning.origins();
        result.bindable = context -> {
            try ( ResultIterator updated = execute( statement, -1 ) ) {
                updated.getNextBatch();
            }
            List<List<PolyValue>> rows = statement.getInsertedRows();
            statement.setInsertedRows( List.of() );
            return Linq4j.asEnumerable( rows ).select( row -> returning.ordinals().stream().map( row::get ).toArray( PolyValue[]::new ) );
        };
        return result;
    }


    /** Report logical target rows once after draining all routed writes, including replicas. */
    public PolyImplementation withMatchedRowCount( int count ) {
        PolyImplementation result = new PolyImplementation( tupleType, dataModel, executionTimeMonitor, preparedResult, kind, statement, resultConvention, resultKind );
        result.bindable = context -> {
            try ( Enumerator<PolyValue[]> writes = enumerable( context ).enumerator() ) {
                while ( writes.moveNext() ) {
                    // Each placement must complete before the logical count is observable.
                }
            }
            return Linq4j.singletonEnumerable( new PolyValue[]{ PolyLong.of( count ) } );
        };
        return result;
    }


    public Enumerable<PolyValue[]> enumerable( DataContext dataContext ) {
        return enumerable( getBindable(), dataContext );
    }


    public static Enumerable<PolyValue[]> enumerable( Bindable<PolyValue[]> bindable, DataContext dataContext ) {
        return bindable.bind( dataContext );
    }


    public static <T> Enumerable<Object> enumerable( Bindable<T> bindable, DataContext dataContext, Function1<T, Object> rowTransform ) {
        return new AbstractEnumerable<>() {
            @Override
            public Enumerator<Object> enumerator() {
                return Linq4j.transform( bindable.bind( dataContext ).enumerator(), rowTransform );
            }
        };
    }


    public Bindable<PolyValue[]> getBindable() {
        if ( Kind.DDL.contains( kind ) ) {
            return dataContext -> Linq4j.singletonEnumerable( new PolyInteger[]{ PolyInteger.of( 1 ) } );
        }

        if ( bindable != null ) {
            return bindable;
        }
        bindable = preparedResult.getBindable();
        return bindable;
    }


    public boolean hasMoreRows() {
        if ( iterator == null ) {
            throw new GenericRuntimeException( "Implementation was not opened" );
        }
        return iterator.hasNext();
    }


    public List<String> getFields() {
        if ( fields != null ) {
            return fields;
        }

        final List<String> fieldNames = QueryProcessorHelpers.getFieldNames(
                QueryProcessorHelpers.makeStruct( statement.getTransaction().getTypeFactory(), getResultRowType() ) );

        this.fields = fieldNames;
        return fieldNames;

    }


    public void setIdentityFields( List<Boolean> fields ) {
        this.identityFields = List.copyOf( fields );
    }


    public List<List<String>> getFieldOrigins() {
        if ( resultOrigins != null ) {
            return resultOrigins;
        }
        return preparedResult == null
                ? Collections.nCopies( getResultRowType().getFieldCount(), null )
                : preparedResult.getFieldOrigins();
    }


    public AlgDataType getResultRowType() {
        if ( kind == Kind.EXPLAIN || (resultKind == ResultKind.UPDATE_COUNT && (kind == Kind.INSERT || kind == Kind.DELETE || kind == Kind.UPDATE)) ) {
            return AlgOptUtil.createDmlRowType( kind, statement.getTransaction().getTypeFactory() );
        }
        return tupleType;
    }


    public ResultIterator execute( Statement statement, int batch ) {
        return execute( statement, batch, false, false, false );
    }


    public ResultIterator execute( Statement statement, int batch, boolean isAnalyzed, boolean isTimed, boolean isIndex ) {
        return new ResultIterator(
                createIterator( getBindable(), statement, isAnalyzed ),
                statement,
                batch,
                isTimed,
                isIndex,
                isAnalyzed,
                tupleType,
                executionTimeMonitor,
                this );
    }


    private Iterator<PolyValue[]> createIterator( Bindable<PolyValue[]> bindable, Statement statement, boolean isAnalyzed ) {
        if ( iterator != null ) {
            return this.iterator;
        }

        boolean materializedUpdate = kind == Kind.UPDATE && statement.getMaterializedDmlRowCount() != null;
        try {
            if ( isAnalyzed ) {
                statement.getOverviewDuration().start( "Execution" );
            }
            final Enumerable<PolyValue[]> enumerable = enumerable( bindable, statement.getDataContext() );

            if ( isAnalyzed ) {
                statement.getOverviewDuration().stop( "Execution" );
            }

            this.iterator = materializedUpdate ? collectUpdateCounts( enumerable ) : enumerable.iterator();
            return this.iterator;
        } catch ( RuntimeException | Error failure ) {
            if ( materializedUpdate ) {
                Transaction transaction = statement.getTransaction();
                if ( transaction.isActive() ) {
                    // A failed write can have reached several rows, placements or indexes.
                    // The transaction has no savepoint covering all of those changes.
                    try {
                        transaction.rollback( failure.getMessage() );
                    } catch ( RuntimeException | Error rollbackFailure ) {
                        failure.addSuppressed( rollbackFailure );
                    }
                }
            }
            throw failure;
        }
    }


    private static Iterator<PolyValue[]> collectUpdateCounts( Enumerable<PolyValue[]> enumerable ) {
        List<PolyValue[]> counts = new ArrayList<>();
        try ( Enumerator<PolyValue[]> updates = enumerable.enumerator() ) {
            while ( updates.moveNext() ) {
                counts.add( updates.current().clone() );
            }
        }
        return counts.iterator();
    }


    public static int getRowsChanged( Statement statement, Iterator<?> iterator, MonitoringType kind ) {
        int rowsChanged = -1;
        Object object;
        while ( iterator.hasNext() ) {
            object = iterator.next();
            int num;
            if ( object != null && object.getClass().isArray() ) {
                Object[] o = (Object[]) object;
                num = ((PolyNumber) o[0]).intValue();
            } else if ( object != null ) {
                num = ((PolyNumber) object).intValue();
            } else {
                throw new GenericRuntimeException( "Result is null" );
            }
            rowsChanged = num;
        }

        Integer logicalRowsChanged = statement.getMaterializedDmlRowCount();
        if ( logicalRowsChanged != null && rowsChanged > logicalRowsChanged ) {
            // A native store reports changes on its own placements. The statement reports logical rows.
            rowsChanged = logicalRowsChanged;
        }
        addMonitoringInformation( statement, kind, rowsChanged );

        // Some stores do not correctly report the number of changed rows (set to zero to avoid assertion error in the MetaResultSet.count() method)
        if ( rowsChanged < 0 ) {
            rowsChanged = 0;
        }

        return rowsChanged;
    }


    public static void addMonitoringInformation( Statement statement, MonitoringType kind, int rowsChanged ) {
        StatementEvent eventData = statement.getMonitoringEvent();
        if ( rowsChanged > 0 ) {
            eventData.setRowCount( rowsChanged );
        }
        if ( MonitoringType.INSERT == kind || MonitoringType.DELETE == kind ) {

            Map<Long, List<PolyValue>> ordered = new HashMap<>();

            List<Map<Long, PolyValue>> values = statement.getDataContext().getParameterValues();
            if ( !values.isEmpty() ) {
                for ( long i = 0; i < statement.getDataContext().getParameterValues().get( 0 ).size(); i++ ) {
                    ordered.put( i, new ArrayList<>() );
                }
            }

            for ( Map<Long, PolyValue> longObjectMap : statement.getDataContext().getParameterValues() ) {
                longObjectMap.forEach( ( k, v ) -> {
                    ordered.get( k ).add( v );
                } );
            }

            eventData.getChangedValues().putAll( ordered );
            if ( MonitoringType.INSERT == kind ) {
                if ( rowsChanged >= 0 ) {
                    eventData.setRowCount( statement.getDataContext().getParameterValues().size() );
                }
            }
        }
    }


}
