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

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.cypher.CypherTestTemplate;


@Tag("adapter")
class GraphEdgeNameTest {

    @Test
    void literalNodeLabelCanCoexistWithAReadOnlyEdgeTable() throws Exception {
        TestHelper.getInstance();
        String graph = "edgeviewnames";
        CypherTestTemplate.createGraph( graph );
        try ( JdbcConnection jdbc = new JdbcConnection( true ); Statement sql = jdbc.getConnection().createStatement() ) {
            CypherTestTemplate.execute( "CREATE (a:customer)-[:KNOWS]->(b:customer), (c:`customer->customer` {marker:1})", graph );
            String name = "\"customer->customer\"";
            try ( ResultSet row = sql.executeQuery( "SELECT JSON_VALUE(n.properties, 'lax $.marker'), e.label FROM "
                    + graph + ".nodes." + name + " n CROSS JOIN " + graph + "." + name + " e" ) ) {
                assertTrue( row.next() );
                assertEquals( "1", row.getString( 1 ) );
                assertEquals( "KNOWS", row.getString( 2 ) );
                assertFalse( row.next() );
            }
            String edges = graph + "." + name;
            CypherTestTemplate.execute( "MATCH (a:customer)-[:KNOWS]->(b:customer) CREATE (a)-[:KNOWN]->(b)", graph );
            try ( ResultSet row = sql.executeQuery( "SELECT label FROM " + edges + " WHERE label = 'KNOWS'" ) ) {
                assertTrue( row.next() );
                assertEquals( "KNOWS", row.getString( 1 ) );
                assertFalse( row.next() );
            }
            assertRejected( sql, "DELETE FROM " + edges );
            assertRejected( sql, "UPDATE " + edges + " SET label = 'NEW'" );
            assertRejected( sql, "INSERT INTO " + edges + " VALUES ('s','t','NEW','{}','e')" );
            try ( ResultSet row = sql.executeQuery( "SELECT count(*) FROM " + edges ) ) {
                assertTrue( row.next() );
                assertEquals( 2, row.getInt( 1 ) );
            }
        } finally {
            CypherTestTemplate.deleteData( graph );
        }
    }


    private static void assertRejected( Statement sql, String dml ) {
        SQLException error = assertThrows( SQLException.class, () -> sql.executeUpdate( dml ) );
        assertTrue( error.getMessage().contains( "Not allowed to perform" ), error::getMessage );
    }

}
