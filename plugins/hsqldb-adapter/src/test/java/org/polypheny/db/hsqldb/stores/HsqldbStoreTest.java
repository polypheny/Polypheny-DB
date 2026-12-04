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

package org.polypheny.db.hsqldb.stores;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import org.apache.commons.dbcp2.BasicDataSource;
import org.hsqldb.types.CharacterType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.polypheny.db.adapter.jdbc.connection.TransactionalConnectionFactory;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;

class HsqldbStoreTest {

    @Test
    void cacheBudgetIsOptionalAndSpecificToFileBackedCachedTables() {
        assertEquals( 0, HsqldbStore.fileCacheSize( Map.of( "type", "File", "tableType", "Cached" ) ) );
        assertEquals( 0, HsqldbStore.fileCacheSize( Map.of( "type", "File", "tableType", "Cached", "cacheSizeKiB", "0" ) ) );
        assertEquals( 0, HsqldbStore.fileCacheSize( Map.of( "type", "Memory", "tableType", "Cached", "cacheSizeKiB", "65536" ) ) );
        assertEquals( 0, HsqldbStore.fileCacheSize( Map.of( "type", "File", "tableType", "Memory", "cacheSizeKiB", "65536" ) ) );
        assertEquals( 65_536, HsqldbStore.fileCacheSize( Map.of( "type", "File", "tableType", "Cached", "cacheSizeKiB", "65536" ) ) );
        assertThrows( GenericRuntimeException.class, () -> HsqldbStore.fileCacheSize( Map.of( "type", "File", "tableType", "Cached", "cacheSizeKiB", "1" ) ) );
        assertThrows( GenericRuntimeException.class, () -> HsqldbStore.fileCacheSize( Map.of( "type", "File", "tableType", "Cached", "cacheSizeKiB", "2147483647" ) ) );
    }


    @Test
    void cacheBudgetChangeTakesEffectOnFirstRecovery( @TempDir Path directory ) throws Exception {
        String url = "jdbc:hsqldb:file:" + directory.resolve( "store" ) + ";shutdown=true";
        try ( BasicDataSource source = new BasicDataSource() ) {
            source.setUrl( url + ";hsqldb.cache_size=4096" );
            source.setUsername( "sa" );
            source.setPassword( "" );
            var connections = new TransactionalConnectionFactory( source, 1, HsqldbSqlDialect.DEFAULT );
            HsqldbStore.applyCacheSizeChange( connections, 0, 0 );
            try ( Connection db = connections.getFreshConnection(); Statement sql = db.createStatement() ) {
                sql.executeUpdate( "SET FILES WRITE DELAY 0" );
                sql.executeUpdate( "CREATE CACHED TABLE t (id INTEGER PRIMARY KEY)" );
                sql.executeUpdate( "INSERT INTO t VALUES (1)" );
                sql.executeUpdate( "CHECKPOINT" );
                assertEquals( 4096 * 1024, activeCacheBytes( sql ) );
            }
            HsqldbStore.applyCacheSizeChange( connections, 0, 65_536 );
            HsqldbStore.applyCacheSizeChange( connections, 65_536, 0 );
            try ( Connection db = connections.getFreshConnection(); Statement sql = db.createStatement() ) {
                sql.executeUpdate( "INSERT INTO t VALUES (2)" );
                sql.executeUpdate( "SHUTDOWN IMMEDIATELY" );
            }
        }
        try ( Connection db = DriverManager.getConnection( url, "sa", "" ); Statement sql = db.createStatement() ) {
            assertEquals( 65_536 * 1024, activeCacheBytes( sql ) );
            try ( ResultSet rows = sql.executeQuery( "SELECT COUNT(*) FROM t" ) ) {
                assertTrue( rows.next() );
                assertEquals( 2, rows.getInt( 1 ) );
            }
        }
    }


    private static int activeCacheBytes( Statement statement ) throws Exception {
        try ( ResultSet value = statement.executeQuery( "SELECT MAX_CACHE_BYTES FROM INFORMATION_SCHEMA.SYSTEM_CACHEINFO" ) ) {
            assertTrue( value.next() );
            return value.getInt( 1 );
        }
    }


    @Test
    void widensLegacyTextInPersistentTables( @TempDir Path directory ) throws Exception {
        String url = "jdbc:hsqldb:file:" + directory.resolve( "store" ) + ";shutdown=true";
        String table = "\"PUBLIC\".\"tab1\"";
        List<String> logicalTextColumns = List.of( "\"col1\"", "\"col2\"" );
        try ( Connection db = DriverManager.getConnection( url, "sa", "" ); Statement sql = db.createStatement() ) {
            sql.executeUpdate( "CREATE CACHED TABLE " + table + " (\"col1\" VARCHAR(200000) PRIMARY KEY, \"col2\" VARCHAR(200000), \"col3\" VARCHAR(200000))" );
            sql.executeUpdate( "CREATE UNIQUE INDEX \"text_index\" ON " + table + " (\"col2\")" );
            sql.executeUpdate( "INSERT INTO " + table + " VALUES ('original', 'indexed', NULL)" );
        }

        String key = "a😀".repeat( 100_001 );
        try ( Connection db = DriverManager.getConnection( url, "sa", "" ); Statement sql = db.createStatement() ) {
            HsqldbStore.widenLegacyTextColumns( sql, table, logicalTextColumns );
            try ( PreparedStatement insert = db.prepareStatement( "INSERT INTO " + table + " VALUES (?, ?, NULL)" ) ) {
                insert.setString( 1, key );
                insert.setString( 2, key );
                assertEquals( 1, insert.executeUpdate() );
                insert.setString( 1, "other" );
                assertThrows( SQLIntegrityConstraintViolationException.class, insert::executeUpdate );
                insert.setString( 1, key );
                insert.setString( 2, "other" );
                assertThrows( SQLIntegrityConstraintViolationException.class, insert::executeUpdate );
            }
        }

        try ( Connection db = DriverManager.getConnection( url, "sa", "" ); Statement sql = db.createStatement() ) {
            HsqldbStore.widenLegacyTextColumns( sql, table, logicalTextColumns );
            try ( ResultSet row = sql.executeQuery( "SELECT * FROM " + table + " WHERE \"col1\" = 'original'" ) ) {
                assertTrue( row.next() );
                assertEquals( "indexed", row.getString( 2 ) );
                assertEquals( CharacterType.maxCharPrecision, row.getMetaData().getPrecision( 1 ) );
                assertEquals( CharacterType.maxCharPrecision, row.getMetaData().getPrecision( 2 ) );
                assertEquals( 200_000, row.getMetaData().getPrecision( 3 ) );
            }
            try ( PreparedStatement query = db.prepareStatement( "SELECT \"col2\" FROM " + table + " WHERE \"col1\" = ?" ) ) {
                query.setString( 1, key );
                try ( ResultSet row = query.executeQuery() ) {
                    assertTrue( row.next() );
                    assertEquals( key, row.getString( 1 ) );
                }
            }
        }
    }

}
