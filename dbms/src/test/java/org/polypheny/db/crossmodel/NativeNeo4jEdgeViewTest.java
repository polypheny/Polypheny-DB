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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonParser;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.cypher.CypherTestTemplate;


/** Run against a dedicated, empty Neo4j instance on the configured loopback Bolt port. */
@Tag( "docker" )
@EnabledIfEnvironmentVariable( named = "POLY_EDGE_NEO4J_PORT", matches = "[0-9]+" )
class NativeNeo4jEdgeViewTest {

    @Test
    public void nativeGraphHasTheSameEdgeRows() throws Exception {
        TestHelper.getInstance();
        int port = Integer.parseInt( System.getenv( "POLY_EDGE_NEO4J_PORT" ) );
        String graph = "nativeedgecrm", store = "nativeedgestore";
        var flag = RuntimeConfig.CROSS_MODEL_DIRECT_EDGE_SCAN;
        boolean old = flag.getBoolean();
        try ( var jdbc = new JdbcConnection( true ); var sql = jdbc.getConnection().createStatement() ) {
            sql.executeUpdate( """
                    ALTER ADAPTERS ADD "nativeedgestore" USING 'Neo4j' AS 'Store' WITH
                     '{"mode":"remote","host":"127.0.0.1","port":"%d","user":"neo4j","password":"fixture-local"}'
                    """.formatted( port ) );
            try {
                CypherTestTemplate.createGraph( graph, store );
                try {
                    CypherTestTemplate.execute( """
                            CREATE (a:customer:staff {id: 1}), (b:customer {id: 2}),
                                   (a)-[:KNOWS {rank:1}]->(b), (a)-[:KNOWS {rank:2}]->(b), (b)-[:BACK]->(a)
                            """, graph );
                    for ( boolean enabled : List.of( false, true ) ) {
                        flag.setBoolean( enabled );
                        String table = graph + ".\"staff->customer\"";
                        Set<String> ids = new HashSet<>();
                        List<Integer> ranks = new ArrayList<>();
                        try ( var edges = sql.executeQuery( "SELECT e._id, e.label, e.properties, a.properties, b.properties FROM "
                                + table + " e JOIN " + graph + ".customer a ON a._id = e.src JOIN " + graph + ".customer b ON b._id = e.tgt" ) ) {
                            while ( edges.next() ) {
                                assertTrue( ids.add( edges.getString( 1 ) ) );
                                assertEquals( "KNOWS", edges.getString( 2 ) );
                                ranks.add( value( edges.getString( 3 ), "rank" ) );
                                assertEquals( 1, value( edges.getString( 4 ), "id" ) );
                                assertEquals( 2, value( edges.getString( 5 ), "id" ) );
                            }
                        }
                        assertEquals( List.of( 1, 2 ), ranks.stream().sorted().toList() );
                        try ( var edges = sql.executeQuery( "SELECT COUNT(*) FROM " + table ) ) {
                            assertTrue( edges.next() );
                            assertEquals( 2, edges.getInt( 1 ) );
                        }
                    }
                } finally {
                    CypherTestTemplate.deleteData( graph );
                }
            } finally {
                TestHelper.dropAdapter( store, sql );
            }
        } finally {
            flag.setBoolean( old );
        }
    }


    private static int value( String json, String key ) {
        return JsonParser.parseString( json ).getAsJsonObject().get( key ).getAsInt();
    }
}
