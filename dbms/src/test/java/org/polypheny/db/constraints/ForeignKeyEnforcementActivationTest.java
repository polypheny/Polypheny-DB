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

package org.polypheny.db.constraints;


import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.config.RuntimeConfig;


/**
 * Switching foreign key enforcement on has to check the rows that are already stored,
 * not only the rows written afterwards.
 */
@SuppressWarnings({ "SqlDialectInspection", "SqlNoDataSourceInspection" })
@Tag("adapter")
public class ForeignKeyEnforcementActivationTest {

    private static final String ENABLE_FOREIGN_KEYS = "ALTER CONFIG 'runtime/foreignKeyEnforcement' SET true";
    private static final String DISABLE_FOREIGN_KEYS = "ALTER CONFIG 'runtime/foreignKeyEnforcement' SET false";


    @BeforeAll
    public static void start() {
        // Ensures that Polypheny-DB is running
        TestHelper.getInstance();
    }


    @AfterEach
    public void cleanUp() throws SQLException {
        try ( JdbcConnection polyphenyDbConnection = new JdbcConnection( true ) ) {
            try ( Statement statement = polyphenyDbConnection.getConnection().createStatement() ) {
                statement.executeUpdate( DISABLE_FOREIGN_KEYS );
                statement.executeUpdate( "DROP TABLE IF EXISTS fk_activation_child" );
                statement.executeUpdate( "DROP TABLE IF EXISTS fk_activation_parent" );
            }
        }
    }


    @Test
    public void enablingIsRejectedWhileAnOrphanRowExists() throws SQLException {
        try ( JdbcConnection polyphenyDbConnection = new JdbcConnection( true ) ) {
            Connection connection = polyphenyDbConnection.getConnection();
            try ( Statement statement = connection.createStatement() ) {
                statement.executeUpdate( DISABLE_FOREIGN_KEYS );
                statement.executeUpdate( "CREATE TABLE fk_activation_parent (id INTEGER NOT NULL, PRIMARY KEY (id))" );
                statement.executeUpdate( "CREATE TABLE fk_activation_child (id INTEGER NOT NULL, parent_id INTEGER NOT NULL, PRIMARY KEY (id))" );
                statement.executeUpdate( "ALTER TABLE fk_activation_child ADD CONSTRAINT fk_activation FOREIGN KEY (parent_id) "
                        + "REFERENCES fk_activation_parent(id) ON UPDATE RESTRICT ON DELETE RESTRICT" );
                statement.executeUpdate( "INSERT INTO fk_activation_parent VALUES (1)" );
                statement.executeUpdate( "INSERT INTO fk_activation_child VALUES (1, 42)" );

                SQLException rejected = assertThrows( SQLException.class, () -> statement.executeUpdate( ENABLE_FOREIGN_KEYS ) );
                assertEquals( "23503", rejected.getSQLState() );
                assertFalse( RuntimeConfig.FOREIGN_KEY_ENFORCEMENT.getBoolean() );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT id, parent_id FROM fk_activation_child" ),
                        ImmutableList.of( new Object[]{ 1, 42 } ) );

                // Once the orphan is repaired, enforcement can be switched on and new orphans are rejected.
                statement.executeUpdate( "UPDATE fk_activation_child SET parent_id = 1 WHERE id = 1" );
                statement.executeUpdate( ENABLE_FOREIGN_KEYS );
                assertTrue( RuntimeConfig.FOREIGN_KEY_ENFORCEMENT.getBoolean() );
                SQLException orphan = assertThrows( SQLException.class, () -> statement.executeUpdate( "INSERT INTO fk_activation_child VALUES (2, 42)" ) );
                assertEquals( "23503", orphan.getSQLState() );
                TestHelper.checkResultSet(
                        statement.executeQuery( "SELECT id, parent_id FROM fk_activation_child" ),
                        ImmutableList.of( new Object[]{ 1, 1 } ) );
            }
        }
    }

}
