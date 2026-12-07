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

package org.polypheny.db.transaction;


import java.text.MessageFormat;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.PolyImplementation;
import org.polypheny.db.adapter.Adapter;
import org.polypheny.db.adapter.index.IndexManager;
import org.polypheny.db.adapter.java.JavaTypeFactory;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.exceptions.ConstraintViolationException;
import org.polypheny.db.algebra.logical.common.LogicalConstraintEnforcer.EnforcementInformation;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.LogicalConstraint;
import org.polypheny.db.catalog.entity.LogicalUser;
import org.polypheny.db.catalog.entity.logical.LogicalKey.EnforcementTime;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.catalog.util.ConstraintCondition;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.monitoring.core.MonitoringServiceProvider;
import org.polypheny.db.monitoring.events.StatementEvent;
import org.polypheny.db.prepare.JavaTypeFactoryImpl;
import org.polypheny.db.processing.ConstraintEnforceAttacher;
import org.polypheny.db.processing.DataMigrator;
import org.polypheny.db.processing.DataMigratorImpl;
import org.polypheny.db.processing.Processor;
import org.polypheny.db.processing.QueryProcessor;
import org.polypheny.db.transaction.QueryAnalyzer.TransactionAnalyzer;
import org.polypheny.db.transaction.locking.Lockable;
import org.polypheny.db.transaction.locking.LockablesRegistry;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.util.DeadlockException;
import org.polypheny.db.view.MaterializedViewManager;


@Slf4j
public class TransactionImpl implements Transaction, Comparable<Object> {

    private static final AtomicLong TRANSACTION_COUNTER = new AtomicLong();

    @Getter
    private final long id;

    @Getter
    private final Instant startedAt = Instant.now();

    @Getter
    private final PolyXid xid;

    @Getter
    private final AtomicBoolean cancelFlag = new AtomicBoolean();

    @Getter
    private boolean isRolledBack = false;

    @Getter
    private final LogicalUser user;
    @Getter
    private final LogicalNamespace defaultNamespace;
    @Getter
    private final TransactionManagerImpl transactionManager;

    @Getter
    private final String origin;

    @Getter
    private final MultimediaFlavor flavor;

    private final TransactionAnalyzer analyzer; // wraps the queryAnalyzer with this transaction context

    private final List<Statement> statements = new ArrayList<>();


    @Getter
    private final Set<LogicalTable> usedTables = new TreeSet<>();

    @Getter
    private final Map<Long, List<LogicalConstraint>> entityConstraints = new HashMap<>();

    @Getter
    private final Set<Adapter<?>> involvedAdapters = new ConcurrentSkipListSet<>( Comparator.comparingLong( a -> a.adapterId ) );

    private boolean useCache = true;

    private boolean acceptsOutdated = false;

    private AccessMode accessMode = AccessMode.NO_ACCESS;

    @Getter
    private final JavaTypeFactory typeFactory = new JavaTypeFactoryImpl();

    private final Catalog catalog = Catalog.getInstance();

    private final Collection<Runnable> commitActions = new ConcurrentLinkedDeque<>();

    private final Collection<ConstraintCondition> commitConstraints = new ConcurrentLinkedDeque<>();

    @Getter
    private final Set<Lockable> lockedEntities = new HashSet<>();

    private boolean releasePhase = false;

    private Runnable rollbackCatalog;


    TransactionImpl(
            PolyXid xid,
            TransactionManagerImpl transactionManager,
            LogicalUser user,
            LogicalNamespace defaultNamespace,
            @Nullable QueryAnalyzer queryAnalyzer,
            String origin,
            MultimediaFlavor flavor ) {
        this.id = TRANSACTION_COUNTER.getAndIncrement();
        this.xid = xid;
        this.transactionManager = transactionManager;
        this.user = user;
        this.defaultNamespace = defaultNamespace;
        this.analyzer = queryAnalyzer == null ? null : new TransactionAnalyzer( queryAnalyzer, this );
        this.origin = origin;
        this.flavor = flavor;
    }


    @Override
    public Snapshot getSnapshot() {
        return catalog.getSnapshot();
    }


    @Override
    public TransactionAnalyzer getAnalyzer() {
        return analyzer;
    }


    @Override
    public QueryAnalyzer getQueryAnalyzer() {
        return analyzer == null ? null : analyzer.getAnalyzer();
    }


    @Override
    public void registerInvolvedAdapter( Adapter<?> adapter ) {
        involvedAdapters.add( adapter );
    }


    private void checkDdlConstraints() {
        List<ConstraintCondition> failures = commitConstraints.stream()
                .filter( constraint -> !constraint.condition().get() )
                .toList();

        if ( !failures.isEmpty() ) {
            String message = "DDL constraints not met: \n"
                    + failures.stream().map( ConstraintCondition::errorMessage ).collect( Collectors.joining( ",\n " ) )
                    + ".\nThere are violated constraints, the transaction was rolled back!";
            String firstState = failures.get( 0 ).sqlState();
            String sqlState = failures.stream().allMatch( constraint -> firstState.equals( constraint.sqlState() ) )
                    ? firstState : "42000";
            throw new TransactionException( message, sqlState );
        }
    }


    @Override
    public void attachCommitAction( Runnable action ) {
        commitActions.add( action );
    }


    @Override
    public void attachCommitConstraint( Supplier<Boolean> constraintChecker, String description ) {
        commitConstraints.add( new ConstraintCondition( constraintChecker, description ) );
    }


    @Override
    public void attachCommitConstraint( Supplier<Boolean> constraintChecker, String description, String sqlState ) {
        commitConstraints.add( new ConstraintCondition( constraintChecker, description, sqlState ) );
    }


    @Override
    public void commit() throws TransactionException {
        commitWithCallback( null );
    }


    @Override
    public void commit( Runnable onCommit ) throws TransactionException {
        commitWithCallback( Objects.requireNonNull( onCommit ) );
    }


    private void commitWithCallback( @Nullable Runnable onCommit ) {
        if ( !isActive() ) {
            log.trace( "This transaction has already been finished!" );
            return;
        }
        try ( QueryExecutionScope.InterruptionPause ignored = QueryExecutionScope.transactionFinishing( true ) ) {
            commitChanges( onCommit );
        } catch ( RuntimeException | Error failure ) {
            if ( isActive() ) {
                try {
                    rollback( failure.getMessage() );
                } catch ( RuntimeException | Error cleanupFailure ) {
                    failure.addSuppressed( cleanupFailure );
                }
            }
            throw failure;
        }
    }


    private void commitChanges( @Nullable Runnable onCommit ) {
        checkDdlConstraints();

        // physical changes
        commitActions.forEach( Runnable::run );

        // Reject predictable commit errors before any adapter publishes its changes.
        involvedAdapters.forEach( adapter -> adapter.validateCommit( xid ) );

        // Prepare to commit changes on all involved adapters and the catalog
        boolean okToCommit = true;
        if ( RuntimeConfig.TWO_PC_MODE.getBoolean() ) {
            for ( Adapter<?> adapter : involvedAdapters ) {
                okToCommit &= adapter.prepare( xid );
            }
        }

        if ( !usedTables.isEmpty() ) {
            Statement statement = createStatement();
            QueryProcessor processor = statement.getQueryProcessor();
            List<EnforcementInformation> infos = ConstraintEnforceAttacher
                    .getConstraintAlg( usedTables, statement, EnforcementTime.ON_COMMIT );
            List<PolyImplementation> results = infos
                    .stream()
                    .map( s -> processor.prepareQuery( AlgRoot.of( s.control(), Kind.SELECT ), s.control().getCluster().getTypeFactory().builder().build(), false, true, false ) ).toList();
            List<List<List<PolyValue>>> resultRows = results.stream().map( result -> result.execute( statement, -1 ).getAllRowsAndClose() ).toList();
            for ( int i = 0; i < resultRows.size(); i++ ) {
                List<List<PolyValue>> rows = resultRows.get( i );
                if ( !rows.isEmpty() ) {
                    int index = rows.get( 0 ).get( 1 ).asNumber().intValue();
                    EnforcementInformation info = infos.get( i );
                    String error = info.errorMessages().get( index ) + "\nThere are violated constraints, the transaction was rolled back!";
                    throw new TransactionException( error, ConstraintViolationException.sqlStateFor( info.errorClasses().get( index ) ) );
                }
            }
        }

        if ( okToCommit ) {
            // Commit changes
            for ( Adapter<?> adapter : involvedAdapters ) {
                adapter.commit( xid );
            }
            if ( involvedAdapters.isEmpty() ) {
                log.debug( "No adapter used." );
            }

            this.statements.forEach( statement -> {
                if ( statement.getMonitoringEvent() != null ) {
                    StatementEvent eventData = statement.getMonitoringEvent();
                    eventData.setCommitted( true );
                    MonitoringServiceProvider.getInstance().monitorEvent( eventData );
                }
            } );

            IndexManager.getInstance().commit( this.xid );
        } else {
            throw new TransactionException( "Unable to prepare all involved entities for commit. Changes have been rolled back." );
        }

        if ( rollbackCatalog != null ) {
            catalog.commit();
        }

        try {
            statements.forEach( Statement::close );
            if ( onCommit != null ) {
                onCommit.run();
            }
        } finally {
            finishTransaction();
        }

        // Handover information about commit to Materialized Manager
        MaterializedViewManager.getInstance().updateCommittedXid( xid );
    }


    @Override
    public void rollback( @Nullable String reason ) throws TransactionException {
        if ( !isActive() ) {
            log.trace( "This transaction has already been finished!" );
            return;
        }
        try ( QueryExecutionScope.InterruptionPause ignored = QueryExecutionScope.transactionFinishing( false ) ) {
            try {
                if ( reason != null ) {
                    log.warn( "Rolling back because: \"{}\" transaction {} ", reason, xid );
                }

                try {
                    for ( Adapter<?> adapter : involvedAdapters ) {
                        adapter.rollback( xid );
                    }
                    IndexManager.getInstance().rollback( this.xid );
                } finally {
                    if ( rollbackCatalog != null ) {
                        rollbackCatalog.run();
                    }
                }
                statements.forEach( statement -> {
                    if ( statement.getMonitoringEvent() != null ) {
                        StatementEvent eventData = statement.getMonitoringEvent();
                        eventData.setCommitted( false );
                        MonitoringServiceProvider.getInstance().monitorEvent( eventData );
                    }
                    statement.close();
                } );
            } finally {
                isRolledBack = true;
                finishTransaction();
                MaterializedViewManager.getInstance().discardRolledBackXid( xid );
            }
        }
    }


    private void finishTransaction() {
        try {
            releaseAllLocks();
        } finally {
            try {
                if ( rollbackCatalog != null ) {
                    rollbackCatalog = null;
                    LockablesRegistry.CATALOG_WRITE_LOCKABLE.release( this );
                }
            } finally {
                transactionManager.removeTransaction( xid );
            }
        }
    }


    @Override
    public boolean isActive() {
        return transactionManager.isActive( xid );
    }


    @Override
    public Processor getProcessor( QueryLanguage language ) {
        // note dl, while caching the processors works in most cases,
        // it can lead to validator bleed when using multiple simultaneous insert for example
        // caching therefore is not possible atm
        return language.processorSupplier().get();
    }


    @Override
    public boolean isAnalyze() {
        return analyzer != null;
    }


    @Override
    public StatementImpl createStatement() {
        if ( !isActive() ) {
            throw new IllegalStateException( "Transaction is not active!" );
        }
        QueryExecutionScope.statementStarted( this );
        StatementImpl statement = new StatementImpl( this );
        statements.add( statement );
        return statement;
    }


    @Override
    public int compareTo( @NonNull Object o ) {
        Transaction that = (Transaction) o;
        return Integer.compare( this.xid.hashCode(), that.getXid().hashCode() );
    }


    @Override
    public int hashCode() {
        return Objects.hash( xid );
    }


    @Override
    public boolean equals( Object o ) {
        if ( this == o ) {
            return true;
        }
        if ( o == null || getClass() != o.getClass() ) {
            return false;
        }
        Transaction that = (Transaction) o;
        return xid.equals( that.getXid() );
    }


    @Override
    public void setUseCache( boolean useCache ) {
        this.useCache = useCache;
    }


    @Override
    public boolean getUseCache() {
        return this.useCache;
    }


    @Override
    public void addUsedTable( LogicalTable table ) {
        this.usedTables.add( table );
    }


    @Override
    public void removeUsedTable( LogicalTable table ) {
        this.usedTables.remove( table );
    }


    @Override
    public void getNewEntityConstraints( long entity ) {
        this.entityConstraints.getOrDefault( entity, List.of() );
    }


    @Override
    public void addNewConstraint( long entityId, LogicalConstraint constraint ) {
        this.entityConstraints.putIfAbsent( entityId, new ArrayList<>() );
        this.entityConstraints.get( entityId ).add( constraint );
    }


    @Override
    public List<LogicalConstraint> getUsedConstraints( long id ) {
        return this.entityConstraints.getOrDefault( id, List.of() );
    }


    @Override
    public void releaseAllLocks() {
        releasePhase = true;
        lockedEntities.forEach( lockedEntity -> {
            try {
                lockedEntity.release( this );
            } catch ( Exception e ) {
                // TODO TH: introduce proper exception type here. Or wrap in release method of lockable
                throw new DeadlockException( MessageFormat.format( "Failed to release lock for transaction {0}", this ) );
            }
        } );
    }


    @Override
    public void acquireCatalogWriteLock() {
        if ( !isActive() || releasePhase ) {
            throw new IllegalStateException( "Cannot acquire catalog lock for a transaction that is finishing or inactive." );
        }
        if ( rollbackCatalog != null ) {
            return;
        }

        // A deadlock can release ordinary locks before rollback. Keep catalog ownership
        // until this transaction has committed or restored its private rollback state.
        Lockable lock = LockablesRegistry.CATALOG_WRITE_LOCKABLE;
        lock.acquire( this, Lockable.LockType.EXCLUSIVE );
        try {
            rollbackCatalog = catalog.captureRollback();
        } catch ( RuntimeException | Error failure ) {
            lock.release( this );
            throw failure;
        }
    }


    @Override
    public void acquireLockable( Lockable lockable, Lockable.LockType lockType ) {
        if ( !isActive() ) {
            throw new IllegalStateException( "Cannot acquire lock: transaction is not active!" );
        }
        if ( releasePhase ) {
            throw new IllegalStateException( "Cannot acquire lock: transaction is in release phase!" );
        }
        lockable.acquire( this, lockType );
        lockedEntities.add( lockable );
    }


    @Override
    public long getNumberOfStatements() {
        return statements.size();
    }


    @Override
    public DataMigrator getDataMigrator() {
        return new DataMigratorImpl();
    }

}
