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

package org.polypheny.db.crossmodel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.LogicalConstraint;
import org.polypheny.db.catalog.entity.logical.LogicalForeignKey;
import org.polypheny.db.catalog.logistic.ConstraintType;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.processing.ConstraintStrategy;


class ForeignKeyCatalogSupportTest {

    @Test
    void constraintNamesAreUniqueAcrossConstraintTypesInBothOrders() throws Exception {
        TestHelper.getInstance();
        try ( var jdbc = new TestHelper.JdbcConnection( true ); var sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE SCHEMA fkcatalogname" );
            try {
                sql.executeUpdate( "CREATE TABLE fkcatalogname.parent (id INTEGER PRIMARY KEY)" );
                sql.executeUpdate( "CREATE TABLE fkcatalogname.child (id INTEGER PRIMARY KEY, pid INTEGER, other INTEGER)" );
                String fk = "ALTER TABLE fkcatalogname.child ADD CONSTRAINT buyer FOREIGN KEY (pid) REFERENCES fkcatalogname.parent(id)";
                String unique = "ALTER TABLE fkcatalogname.child ADD CONSTRAINT buyer UNIQUE (other)";
                long childId = Catalog.snapshot().rel().getTable( "fkcatalogname", "child" ).orElseThrow().id;
                sql.executeUpdate( fk );
                assertThrows( SQLException.class, () -> sql.executeUpdate( unique ) );
                assertEquals( ConstraintType.FOREIGN, Catalog.snapshot().rel().getConstraint( childId, "buyer" ).orElseThrow().type );
                sql.executeUpdate( "ALTER TABLE fkcatalogname.child DROP CONSTRAINT buyer" );
                sql.executeUpdate( unique );
                assertThrows( SQLException.class, () -> sql.executeUpdate( fk ) );
                assertEquals( ConstraintType.UNIQUE, Catalog.snapshot().rel().getConstraint( childId, "buyer" ).orElseThrow().type );
                assertTrue( Catalog.snapshot().rel().getForeignKeys( childId ).isEmpty() );

                sql.executeUpdate( fk.replace( "CONSTRAINT buyer", "CONSTRAINT legacy" ) );
                // Simulate a catalog persisted before cross-type name validation was introduced.
                var child = Catalog.snapshot().rel().getTable( childId ).orElseThrow();
                var catalog = Catalog.getInstance().getLogicalRel( child.namespaceId );
                var uniqueRecord = Catalog.snapshot().rel().getConstraint( childId, "buyer" ).orElseThrow();
                catalog.getConstraints().put( uniqueRecord.id, new LogicalConstraint( uniqueRecord.id, uniqueRecord.keyId,
                        ConstraintType.UNIQUE, "legacy", uniqueRecord.key ) );
                Catalog.getInstance().updateSnapshot();
                assertThrows( SQLException.class, () -> sql.executeUpdate( "ALTER TABLE fkcatalogname.child DROP CONSTRAINT legacy" ) );
                assertEquals( 2, Catalog.snapshot().rel().getConstraints( childId ).stream().filter( c -> c.name.equals( "legacy" ) ).count() );
                sql.executeUpdate( "ALTER TABLE fkcatalogname.child DROP FOREIGN KEY legacy" );
                sql.executeUpdate( "ALTER TABLE fkcatalogname.child DROP CONSTRAINT legacy" );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS fkcatalogname.child" );
                sql.executeUpdate( "DROP SCHEMA fkcatalogname" );
            }
        }
    }


    @Test
    void foreignKeysFollowEquivalentUniquenessAcrossNamespaces() throws Exception {
        TestHelper.getInstance();
        String store = "fkcatalogstore";
        try ( var jdbc = new TestHelper.JdbcConnection( true ); var sql = jdbc.getConnection().createStatement() ) {
            TestHelper.addHsqldb( store, sql );
            sql.executeUpdate( "CREATE SCHEMA fkcatalogtarget" );
            sql.executeUpdate( "CREATE SCHEMA fkcataloga" );
            try {
                sql.executeUpdate( "CREATE TABLE fkcatalogtarget.parent (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER NOT NULL, other INTEGER) ON STORE " + store );
                sql.executeUpdate( "CREATE TABLE fkcataloga.child (id INTEGER PRIMARY KEY, x INTEGER, y INTEGER) ON STORE " + store );
                String alter = "ALTER TABLE fkcatalogtarget.parent ";
                sql.executeUpdate( alter + "ADD CONSTRAINT uq_ab UNIQUE (a,b)" );
                sql.executeUpdate( "ALTER TABLE fkcataloga.child ADD CONSTRAINT buyer FOREIGN KEY (x,y) REFERENCES fkcatalogtarget.parent(b,a)" );
                long childId = Catalog.snapshot().rel().getTable( "fkcataloga", "child" ).orElseThrow().id;
                long parentId = Catalog.snapshot().rel().getTable( "fkcatalogtarget", "parent" ).orElseThrow().id;
                var original = Catalog.snapshot().rel().getForeignKey( childId, "buyer" ).orElseThrow();
                sql.executeUpdate( alter + "ADD UNIQUE INDEX ix_ba ON (b,a) ON STORE " + store );
                long indexKey = Catalog.snapshot().rel().getIndex( parentId, "ix_ba" ).orElseThrow().keyId;
                assertNotEquals( original.referencedKeyId, indexKey );
                sql.executeUpdate( alter + "DROP CONSTRAINT uq_ab" );
                assertTarget( original, indexKey );
                assertThrows( SQLException.class, () -> sql.executeUpdate( alter + "DROP INDEX ix_ba" ) );
                assertReboundKeyEnforced( sql );

                // A second provider can replace the index again; the FK's declared order and identity stay fixed.
                sql.executeUpdate( alter + "ADD CONSTRAINT uq_again UNIQUE (a,b)" );
                long constraintKey = Catalog.snapshot().rel().getConstraint( parentId, "uq_again" ).orElseThrow().keyId;
                sql.executeUpdate( alter + "DROP INDEX ix_ba" );
                assertTarget( original, constraintKey );
                assertThrows( SQLException.class, () -> sql.executeUpdate( alter + "DROP CONSTRAINT uq_again" ) );
                assertTarget( original, constraintKey );
                sql.executeUpdate( "ALTER TABLE fkcataloga.child DROP CONSTRAINT buyer" );
                sql.executeUpdate( alter + "DROP CONSTRAINT uq_again" );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS fkcataloga.child" );
                sql.executeUpdate( "DROP SCHEMA fkcataloga" );
                sql.executeUpdate( "DROP SCHEMA fkcatalogtarget" );
                TestHelper.dropAdapter( store, sql );
            }
        }
    }


    @Test
    void aPrimaryKeyAndUniqueConstraintCanSupportTheSameForeignKey() throws Exception {
        TestHelper.getInstance();
        try ( var jdbc = new TestHelper.JdbcConnection( true ); var sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE SCHEMA fkcatalogpk" );
            try {
                sql.executeUpdate( "CREATE TABLE fkcatalogpk.parent (id INTEGER PRIMARY KEY, other INTEGER NOT NULL)" );
                sql.executeUpdate( "CREATE TABLE fkcatalogpk.child (id INTEGER PRIMARY KEY, pid INTEGER)" );
                sql.executeUpdate( "ALTER TABLE fkcatalogpk.child ADD CONSTRAINT buyer FOREIGN KEY (pid) REFERENCES fkcatalogpk.parent(id)" );
                long childId = Catalog.snapshot().rel().getTable( "fkcatalogpk", "child" ).orElseThrow().id;
                long parentId = Catalog.snapshot().rel().getTable( "fkcatalogpk", "parent" ).orElseThrow().id;
                var original = Catalog.snapshot().rel().getForeignKey( childId, "buyer" ).orElseThrow();
                sql.executeUpdate( "ALTER TABLE fkcatalogpk.parent ADD CONSTRAINT uq_id UNIQUE (id)" );
                sql.executeUpdate( "ALTER TABLE fkcatalogpk.parent DROP PRIMARY KEY" );
                long unique = Catalog.snapshot().rel().getConstraint( parentId, "uq_id" ).orElseThrow().keyId;
                assertTarget( original, unique );
                assertFalse( Catalog.snapshot().rel().isPrimaryKey( unique ) );
                assertDmlWithUniqueTarget( sql );
                assertThrows( SQLException.class, () -> sql.executeUpdate( "ALTER TABLE fkcatalogpk.parent DROP CONSTRAINT uq_id" ) );
                sql.executeUpdate( "ALTER TABLE fkcatalogpk.parent ADD PRIMARY KEY (id)" );
                sql.executeUpdate( "ALTER TABLE fkcatalogpk.parent DROP CONSTRAINT uq_id" );
                assertTarget( original, Catalog.snapshot().rel().getTable( parentId ).orElseThrow().primaryKey );
                assertThrows( SQLException.class, () -> sql.executeUpdate( "ALTER TABLE fkcatalogpk.parent DROP PRIMARY KEY" ) );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS fkcatalogpk.child" );
                sql.executeUpdate( "DROP SCHEMA fkcatalogpk" );
            }
        }
    }


    @Test
    void primaryKeyRemovalPreservesRoutableLayouts() throws Exception {
        TestHelper.getInstance();
        String table = "fkcataloglayout.parent";
        String primary = "fkcatalogprimary";
        String store = "fkcatalogreplica";
        try ( var jdbc = new TestHelper.JdbcConnection( true ); var sql = jdbc.getConnection().createStatement() ) {
            TestHelper.addHsqldb( primary, sql );
            TestHelper.addHsqldb( store, sql );
            sql.executeUpdate( "CREATE SCHEMA fkcataloglayout" );
            try {
                sql.executeUpdate( "CREATE TABLE " + table + " (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, qty INTEGER) ON STORE " + primary );
                sql.executeUpdate( "ALTER TABLE " + table + " ADD CONSTRAINT uq_id UNIQUE (id)" );
                sql.executeUpdate( "ALTER TABLE " + table + " PARTITION BY HASH (bucket) PARTITIONS 2" );
                sql.executeUpdate( "ALTER TABLE " + table + " ADD PLACEMENT (id,bucket) ON STORE " + store );
                var failure = assertThrows( SQLException.class, () -> sql.executeUpdate( "ALTER TABLE " + table + " DROP PRIMARY KEY" ) );
                assertTrue( failure.getMessage().contains( "vertically partitioned" ), failure.getMessage() );
                assertTrue( Catalog.snapshot().rel().getTable( "fkcataloglayout", "parent" ).orElseThrow().primaryKey != null );
                sql.executeUpdate( "ALTER TABLE " + table + " MODIFY PLACEMENT ADD COLUMN qty ON STORE " + store );
                sql.executeUpdate( "ALTER TABLE " + table + " DROP PRIMARY KEY" );
                sql.executeUpdate( "INSERT INTO " + table + " VALUES (1,1,5),(2,2,8)" );
                sql.executeUpdate( "UPDATE " + table + " SET qty=9 WHERE bucket=1" );
                sql.executeUpdate( "DELETE FROM " + table + " WHERE bucket=2" );
                // Isolate the added replica so the final query cannot take the original placement.
                sql.executeUpdate( "ALTER TABLE " + table + " DROP PLACEMENT ON STORE " + primary );
                try ( var rows = sql.executeQuery( "SELECT id,qty FROM " + table ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 1, rows.getInt( 1 ) );
                    assertEquals( 9, rows.getInt( 2 ) );
                    assertFalse( rows.next() );
                }
            } finally {
                sql.executeUpdate( "DROP SCHEMA fkcataloglayout" );
                TestHelper.dropAdapter( store, sql );
                TestHelper.dropAdapter( primary, sql );
            }
        }
    }


    @Test
    void materializedWritesUseANonNullUniqueKeyAfterPrimaryKeyRemoval() throws Exception {
        TestHelper.getInstance();
        String table = "fkcatalogmaterialized.parent";
        try ( var jdbc = new TestHelper.JdbcConnection( true ); var sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE SCHEMA fkcatalogmaterialized" );
            try {
                sql.executeUpdate( "CREATE TABLE " + table + " (id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, amount DECIMAL(12,4))" );
                sql.executeUpdate( "ALTER TABLE " + table + " ADD CONSTRAINT uq_id UNIQUE (id)" );
                sql.executeUpdate( "INSERT INTO " + table + " (amount) VALUES (2)" );
                String insert = "INSERT INTO " + table + " SELECT id+10, amount+0.12345 FROM " + table + " WHERE id=1 RETURNING id,amount";
                BigDecimal reference;
                try ( var rows = sql.executeQuery( insert ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 11, rows.getInt( 1 ) );
                    reference = rows.getBigDecimal( 2 );
                    assertFalse( rows.next() );
                }
                assertEquals( 1, sql.executeUpdate( "UPDATE " + table + " SET id=DEFAULT WHERE id=11" ) );
                sql.executeUpdate( "DELETE FROM " + table + " WHERE id=2" );
                sql.executeUpdate( "ALTER TABLE " + table + " ALTER COLUMN id RESTART WITH 2" );
                sql.executeUpdate( "ALTER TABLE " + table + " DROP PRIMARY KEY" );
                try ( var rows = sql.executeQuery( insert ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 11, rows.getInt( 1 ) );
                    assertEquals( reference, rows.getBigDecimal( 2 ) );
                    assertFalse( rows.next() );
                }
                try ( var rows = sql.executeQuery( "SELECT amount FROM " + table + " WHERE id=11" ) ) {
                    assertTrue( rows.next() );
                    assertEquals( reference, rows.getBigDecimal( 1 ) );
                }
                assertEquals( 1, sql.executeUpdate( "UPDATE " + table + " SET id=DEFAULT WHERE id=11" ) );
                try ( var rows = sql.executeQuery( "SELECT id FROM " + table + " ORDER BY id" ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 1, rows.getInt( 1 ) );
                    assertTrue( rows.next() );
                    assertEquals( 2, rows.getInt( 1 ) );
                    assertFalse( rows.next() );
                }
            } finally {
                sql.executeUpdate( "DROP SCHEMA fkcatalogmaterialized" );
            }
        }
    }


    @Test
    void updatedKeyNamedCountDoesNotShadowTheDuplicateCount() throws Exception {
        TestHelper.getInstance();
        boolean unique = RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.getBoolean();
        Enum<?> strategy = RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.getEnum();
        String table = "fkcatalogcount.orders";
        try ( var jdbc = new TestHelper.JdbcConnection( true ); var sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( "CREATE SCHEMA fkcatalogcount" );
            try {
                sql.executeUpdate( "CREATE TABLE " + table + " (\"count\" INTEGER PRIMARY KEY)" );
                RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( true );
                RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.setEnum( ConstraintStrategy.BEFORE_QUERY_EXECUTION );
                TestHelper.getInstance().resetCaches();
                sql.executeUpdate( "INSERT INTO " + table + " VALUES (1),(2)" );
                assertEquals( 1, sql.executeUpdate( "UPDATE " + table + " SET \"count\"=5 WHERE \"count\"=1" ) );
                assertThrows( SQLException.class, () -> sql.executeUpdate( "UPDATE " + table + " SET \"count\"=8" ) );
                try ( var rows = sql.executeQuery( "SELECT \"count\" FROM " + table + " ORDER BY \"count\"" ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 2, rows.getInt( 1 ) );
                    assertTrue( rows.next() );
                    assertEquals( 5, rows.getInt( 1 ) );
                    assertFalse( rows.next() );
                }
            } finally {
                RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.setEnum( strategy );
                RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( unique );
                TestHelper.getInstance().resetCaches();
                sql.executeUpdate( "DROP SCHEMA fkcatalogcount" );
            }
        }
    }


    private static void assertDmlWithUniqueTarget( Statement sql ) throws SQLException {
        boolean previousFk = RuntimeConfig.FOREIGN_KEY_ENFORCEMENT.getBoolean();
        boolean previousUnique = RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.getBoolean();
        Enum<?> previousStrategy = RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.getEnum();
        try {
            RuntimeConfig.FOREIGN_KEY_ENFORCEMENT.setBoolean( true );
            RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( true );
            for ( var strategy : ConstraintStrategy.values() ) {
                RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.setEnum( strategy );
                TestHelper.getInstance().resetCaches();
                assertEquals( 2, sql.executeUpdate( "INSERT INTO fkcatalogpk.parent VALUES (1,10),(2,11)" ) );
                assertEquals( 1, sql.executeUpdate( "INSERT INTO fkcatalogpk.child VALUES (101,1)" ) );
                assertEquals( 1, sql.executeUpdate( "INSERT INTO fkcatalogpk.child VALUES (102,1)" ) );
                sql.getConnection().commit();
                // Revalidation on enable must also accept two orders for the same buyer.
                RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( false );
                RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( true );
                assertEquals( 1, sql.executeUpdate( "UPDATE fkcatalogpk.parent SET other=12 WHERE id=1" ) );
                assertEquals( 1, sql.executeUpdate( "UPDATE fkcatalogpk.parent SET id=id WHERE id=1" ) );
                // One statement retains the referenced key, and changes the unreferenced one.
                assertEquals( 2, sql.executeUpdate( "UPDATE fkcatalogpk.parent SET id=id+id-1" ) );
                sql.getConnection().commit();
                assertForeignKeyViolation( sql, "UPDATE fkcatalogpk.parent SET id=5 WHERE id=1" );
                assertForeignKeyViolation( sql, "DELETE FROM fkcatalogpk.parent WHERE id=1" );
                assertForeignKeyViolation( sql, "INSERT INTO fkcatalogpk.child VALUES (103,5)" );
                var duplicate = assertThrows( SQLException.class, () -> {
                    sql.executeUpdate( "UPDATE fkcatalogpk.parent SET id=1 WHERE id=3" );
                    sql.getConnection().commit();
                } );
                assertTrue( duplicate.getMessage().contains( "uq_id" ), duplicate.getMessage() );
                sql.getConnection().rollback();
                try ( var rows = sql.executeQuery( "SELECT COUNT(*) FROM fkcatalogpk.child WHERE pid=1" ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 2, rows.getInt( 1 ) );
                }
                assertEquals( 2, sql.executeUpdate( "DELETE FROM fkcatalogpk.child" ) );
                assertEquals( 2, sql.executeUpdate( "DELETE FROM fkcatalogpk.parent" ) );
                sql.getConnection().commit();
            }
        } finally {
            RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.setEnum( previousStrategy );
            RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( previousUnique );
            RuntimeConfig.FOREIGN_KEY_ENFORCEMENT.setBoolean( previousFk );
            TestHelper.getInstance().resetCaches();
        }
    }


    private static void assertReboundKeyEnforced( Statement sql ) throws SQLException {
        sql.executeUpdate( "INSERT INTO fkcatalogtarget.parent (id,a,b) VALUES (1,10,20),(2,11,20)" );
        sql.getConnection().commit();
        boolean previousEnforcement = RuntimeConfig.FOREIGN_KEY_ENFORCEMENT.getBoolean();
        Enum<?> previousStrategy = RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.getEnum();
        try {
            RuntimeConfig.FOREIGN_KEY_ENFORCEMENT.setBoolean( true );
            for ( var strategy : ConstraintStrategy.values() ) {
                RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.setEnum( strategy );
                TestHelper.getInstance().resetCaches();
                assertEquals( 1, sql.executeUpdate( "INSERT INTO fkcataloga.child VALUES (1,20,10)" ) );
                sql.getConnection().commit();
                assertEquals( 1, sql.executeUpdate( "UPDATE fkcataloga.child SET y=11 WHERE id=1" ) );
                sql.getConnection().commit();
                assertEquals( 2, sql.executeUpdate( "INSERT INTO fkcataloga.child VALUES (3,NULL,99),(4,99,NULL)" ) );
                sql.getConnection().commit();
                assertEquals( 1, sql.executeUpdate( "UPDATE fkcatalogtarget.parent SET b=b WHERE id=2" ) );
                assertEquals( 1, sql.executeUpdate( "UPDATE fkcatalogtarget.parent SET other=8 WHERE id=2" ) );
                sql.getConnection().commit();
                assertForeignKeyViolation( sql, "UPDATE fkcatalogtarget.parent SET a=12 WHERE id=2" );
                assertForeignKeyViolation( sql, "UPDATE fkcatalogtarget.parent SET a=NULL WHERE id=2" );
                assertEquals( 1, sql.executeUpdate( "UPDATE fkcatalogtarget.parent SET a=NULL WHERE id=1" ) );
                assertEquals( 1, sql.executeUpdate( "UPDATE fkcatalogtarget.parent SET a=a WHERE id=1" ) );
                assertEquals( 1, sql.executeUpdate( "UPDATE fkcatalogtarget.parent SET a=10 WHERE id=1" ) );
                sql.getConnection().commit();
                // Both values exist, but the FK matches the ordered pair (b,a), not (a,b).
                assertForeignKeyViolation( sql, "INSERT INTO fkcataloga.child VALUES (2,11,20)" );
                assertForeignKeyViolation( sql, "DELETE FROM fkcatalogtarget.parent WHERE id=2" );
                try ( var rows = sql.executeQuery( "SELECT x,y FROM fkcataloga.child WHERE id IN (1,2)" ) ) {
                    assertTrue( rows.next() );
                    assertEquals( 20, rows.getInt( 1 ) );
                    assertEquals( 11, rows.getInt( 2 ) );
                    assertFalse( rows.next() );
                }
                assertEquals( 3, sql.executeUpdate( "DELETE FROM fkcataloga.child" ) );
                sql.getConnection().commit();
            }
        } finally {
            RuntimeConfig.CONSTRAINT_ENFORCEMENT_STRATEGY.setEnum( previousStrategy );
            RuntimeConfig.FOREIGN_KEY_ENFORCEMENT.setBoolean( previousEnforcement );
            TestHelper.getInstance().resetCaches();
        }
    }


    private static void assertForeignKeyViolation( Statement sql, String query ) throws SQLException {
        var violation = assertThrows( SQLException.class, () -> {
            sql.executeUpdate( query );
            sql.getConnection().commit();
        } );
        assertTrue( violation.getMessage().contains( "buyer" ), violation.getMessage() );
        sql.getConnection().rollback();
    }


    private static void assertTarget( LogicalForeignKey original, long expectedTarget ) {
        var snapshot = Catalog.snapshot().rel();
        var actual = snapshot.getForeignKey( original.entityId, original.name ).orElseThrow();
        assertEquals( original.id, actual.id );
        assertEquals( original.fieldIds, actual.fieldIds );
        assertEquals( original.referencedKeyFieldIds, actual.referencedKeyFieldIds );
        assertEquals( expectedTarget, actual.referencedKeyId );
        var companion = snapshot.getConstraint( original.entityId, original.name ).orElseThrow();
        assertEquals( expectedTarget, ((LogicalForeignKey) companion.key).referencedKeyId );
    }
}
