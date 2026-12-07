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

package org.polypheny.db.crossmodel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.transaction.ConcurrencyTestUtils;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.transaction.locking.LockableImpl;
import org.polypheny.db.transaction.locking.LockableUtils;


class ForeignKeyGraphIsolationTest {

    private static final String SCHEMA = "fkisolation";


    @Test
    void foreignKeyReadBlocksAnSqlWriterUntilCommit() throws Exception {
        var helper = TestHelper.getInstance();
        try ( var jdbc = new JdbcConnection( true ); var sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE SCHEMA " + SCHEMA );
            try {
                sql.executeUpdate( "CREATE TABLE fkisolation.customers (id INTEGER PRIMARY KEY)" );
                sql.executeUpdate( "CREATE TABLE fkisolation.orders (id INTEGER PRIMARY KEY, buyer INTEGER, qty INTEGER)" );
                sql.executeUpdate( "ALTER TABLE fkisolation.orders ADD CONSTRAINT placed FOREIGN KEY (buyer) REFERENCES fkisolation.customers(id)" );
                sql.executeUpdate( "INSERT INTO fkisolation.customers VALUES (1)" );
                sql.executeUpdate( "INSERT INTO fkisolation.orders VALUES (7,1,50)" );

                var reader = helper.getTransaction();
                var writerThread = Executors.newSingleThreadExecutor();
                try {
                    assertEquals( 50, readQuantity( reader, helper ) );
                    var orders = Catalog.snapshot().rel().getTable( SCHEMA, "orders" ).orElseThrow();
                    var customers = Catalog.snapshot().rel().getTable( SCHEMA, "customers" ).orElseThrow();
                    for ( var input : List.of( orders, customers ) ) {
                        var lock = (LockableImpl) LockableUtils.deriveLockable( input );
                        assertTrue( lock.getCopyOfOwners().contains( reader ), input.name );
                    }
                    var ready = new CountDownLatch( 1 );
                    var write = writerThread.submit( () -> {
                        try ( var writer = new JdbcConnection( false ); var update = writer.getConnection().createStatement() ) {
                            ready.countDown();
                            int changed = update.executeUpdate( "UPDATE fkisolation.orders SET qty = 51 WHERE id = 7" );
                            writer.getConnection().commit();
                            return changed;
                        }
                    } );
                    assertTrue( ready.await( 10, TimeUnit.SECONDS ) );
                    assertThrows( TimeoutException.class, () -> write.get( 250, TimeUnit.MILLISECONDS ) );
                    assertEquals( 50, readQuantity( reader, helper ) );
                    reader.commit();
                    assertEquals( 1, write.get( 10, TimeUnit.SECONDS ) );
                } finally {
                    if ( reader.isActive() ) {
                        reader.rollback( "Release reader locks" );
                    }
                    writerThread.shutdownNow();
                }
                try ( var rows = sql.executeQuery( "SELECT qty FROM fkisolation.orders WHERE id = 7" ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 51, rows.getInt( 1 ) );
                    assertFalse( rows.next() );
                }
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS fkisolation.orders" );
                sql.executeUpdate( "DROP SCHEMA " + SCHEMA );
            }
        }
    }


    private static int readQuantity( Transaction transaction, TestHelper helper ) {
        var results = ConcurrencyTestUtils.executeStatement(
                "MATCH (o:orders)-[:placed]->(:customers) RETURN o.qty", "cypher", SCHEMA, transaction, helper );
        var result = results.get( 0 );
        result.getException().ifPresent( error -> fail( "FK traversal failed", error ) );
        var rows = result.getIterator().getAllRowsAndClose();
        assertEquals( 1, rows.size() );
        return rows.get( 0 ).get( 0 ).asNumber().IntValue();
    }

}
