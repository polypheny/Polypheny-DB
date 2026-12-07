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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.collect.ImmutableMultiset;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.polypheny.db.TestHelper;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.enumerable.EnumerableJoin;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.information.InformationPolyAlg.PlanType;
import org.polypheny.db.languages.LanguageManager;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.processing.QueryContext;
import org.polypheny.db.prepare.Prepare.PreparedResultImpl;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.webui.PolyPlanBuilder;
import org.polypheny.jdbc.PolyConnection;
import org.polypheny.jdbc.multimodel.RelationalResult;


class ForeignKeyGraphViewTest extends CrossModelTestTemplate {

    private static final String SCHEMA = "fkgraphsales";
    private static final String ORDERS = SCHEMA + ".orders";
    private static final String CUSTOMERS = SCHEMA + ".customers";
    private static final String STORE = "fkgraphreplica";
    private static final String PRIMARY = "fkgraphprimary";
    private static final String PATTERN = "MATCH (o:orders)-[:placed_by]->(c:customers) RETURN o.order_id, c.region, c.user_id, o.quantity";


    @BeforeAll
    static void start() {
        TestHelper.getInstance();
    }


    @Test
    void declaredForeignKeysMatchTheSqlJoinAcrossFourLayouts() {
        executeStatements( ( sql, connection ) -> {
            TestHelper.addHsqldb( PRIMARY, sql );
            TestHelper.addHsqldb( STORE, sql );
            sql.executeUpdate( "CREATE SCHEMA " + SCHEMA );
            sql.executeUpdate( "CREATE SCHEMA fkgraphremote" );
            try {
                sql.executeUpdate( "CREATE TABLE " + CUSTOMERS + " (region INTEGER NOT NULL, user_id INTEGER NOT NULL, PRIMARY KEY (region, user_id)) ON STORE " + PRIMARY );
                sql.executeUpdate( "CREATE TABLE " + ORDERS + " (order_id INTEGER PRIMARY KEY, region INTEGER, user_id INTEGER, alt_user INTEGER, alt_region INTEGER, quantity INTEGER) ON STORE " + PRIMARY );
                sql.executeUpdate( "CREATE TABLE fkgraphremote.customers (user_id INTEGER PRIMARY KEY) ON STORE " + PRIMARY );
                sql.executeUpdate( "INSERT INTO fkgraphremote.customers VALUES (1), (2)" );
                sql.executeUpdate( "CREATE TABLE " + SCHEMA + ".isolated (only_id INTEGER PRIMARY KEY) ON STORE " + PRIMARY );
                sql.executeUpdate( "INSERT INTO " + SCHEMA + ".isolated VALUES (8)" );
                sql.executeUpdate( "CREATE VIEW " + SCHEMA + ".customer_view AS SELECT user_id FROM " + CUSTOMERS );
                sql.executeUpdate( "INSERT INTO " + CUSTOMERS + " VALUES (10,1), (10,2), (20,2), (20,3)" );
                sql.executeUpdate( "INSERT INTO " + ORDERS + " VALUES (1,10,1,NULL,NULL,2), (2,10,2,2,10,1), (3,20,2,NULL,10,4), (4,NULL,2,NULL,NULL,9)" );
                connection.commit();
                assertEquals( 0, cypher( PATTERN ).rows.size(), "Business keys alone create no graph edges" );

                sql.executeUpdate( "ALTER TABLE " + ORDERS + " ADD CONSTRAINT placed_by FOREIGN KEY (region, user_id) REFERENCES " + CUSTOMERS + "(region, user_id)" );
                sql.executeUpdate( "ALTER TABLE " + ORDERS + " ADD CONSTRAINT remote_buyer FOREIGN KEY (user_id) REFERENCES fkgraphremote.customers(user_id)" );
                sql.executeUpdate( "ALTER TABLE " + ORDERS + " ADD CONSTRAINT alternate FOREIGN KEY (alt_user, alt_region) REFERENCES " + CUSTOMERS + "(user_id, region)" );
                connection.commit();
                assertMapping( sql );
                assertThrows( SQLException.class, () -> sql.executeUpdate( "ALTER TABLE " + CUSTOMERS + " DROP PRIMARY KEY" ) );
                assertThrows( SQLException.class, () -> sql.executeUpdate( "ALTER TABLE fkgraphremote.customers DROP PRIMARY KEY" ) );

                sql.executeUpdate( "ALTER TABLE " + ORDERS + " PARTITION BY HASH (order_id) PARTITIONS 2" );
                connection.commit();
                assertMapping( sql );

                sql.executeUpdate( "ALTER TABLE " + ORDERS + " ADD PLACEMENT ON STORE " + STORE );
                connection.commit();
                assertMapping( sql );

                sql.executeUpdate( "ALTER TABLE " + ORDERS + " MODIFY PLACEMENT DROP COLUMN quantity ON STORE " + PRIMARY );
                sql.executeUpdate( "ALTER TABLE " + ORDERS + " MODIFY PLACEMENT DROP COLUMN user_id ON STORE " + STORE );
                connection.commit();
                assertMapping( sql );

                var path = cypher( PATTERN );
                assertAll(
                        () -> assertEquals( path.integerRows(), replay( path ).integerRows() ),
                        () -> assertWholeGraph( replay( cypher( "MATCH (*)" ) ) ) );
                sql.executeUpdate( "UPDATE " + ORDERS + " SET user_id=1 WHERE order_id=2" );
                connection.commit();
                assertEquals( ImmutableMultiset.of( List.of( 2, 1 ) ), cypher(
                        "MATCH (o:orders {order_id:2})-[:placed_by]->(c:customers) RETURN o.order_id,c.user_id" ).integerRows() );
                assertEquals( 0, cypher( "MATCH (:orders {order_id:2})-[:placed_by]->(:customers {user_id:2}) RETURN count(*)" ).scalarCount() );
                sql.executeUpdate( "ALTER TABLE " + ORDERS + " DROP FOREIGN KEY alternate" );
                connection.commit();
                assertEquals( 0, cypher( "MATCH (:orders)-[:alternate]->(:customers) RETURN count(*)" ).scalarCount() );
                assertEquals( 3, cypher( PATTERN ).rows.size() );
                var logical = Catalog.snapshot().rel();
                long ordersId = logical.getTable( SCHEMA, "orders" ).orElseThrow().id;
                assertTrue( logical.getForeignKeys( ordersId ).stream().noneMatch( fk -> fk.name.equals( "alternate" ) ) );

                sql.executeUpdate( "ALTER TABLE " + ORDERS + " ADD CONSTRAINT billing FOREIGN KEY (region, user_id) REFERENCES " + CUSTOMERS + "(region, user_id)" );
                connection.commit();
                assertEquals( 6, cypher( "MATCH (:orders)-[r]->(:customers) RETURN count(r)" ).scalarCount() );
                assertThrows( SQLException.class, () -> sql.executeUpdate( "ALTER TABLE " + ORDERS
                        + " ADD CONSTRAINT billing FOREIGN KEY (alt_region, alt_user) REFERENCES " + CUSTOMERS + "(region, user_id)" ) );
                assertEquals( 6, cypher( "MATCH (:orders)-[r]->(:customers) RETURN count(r)" ).scalarCount() );
                sql.executeUpdate( "ALTER TABLE " + ORDERS + " DROP FOREIGN KEY placed_by" );
                connection.commit();
                assertEquals( 0, cypher( PATTERN ).rows.size() );
                assertEquals( 3, cypher( "MATCH (:orders)-[:billing]->(:customers) RETURN count(*)" ).scalarCount() );
            } finally {
                sql.executeUpdate( "DROP VIEW IF EXISTS " + SCHEMA + ".customer_view" );
                sql.executeUpdate( "DROP TABLE IF EXISTS " + ORDERS );
                sql.executeUpdate( "DROP TABLE IF EXISTS " + CUSTOMERS );
                sql.executeUpdate( "DROP SCHEMA " + SCHEMA );
                sql.executeUpdate( "DROP SCHEMA fkgraphremote" );
                TestHelper.dropAdapter( STORE, sql );
                TestHelper.dropAdapter( PRIMARY, sql );
            }
        } );
    }


    @Test
    void repeatedNodeBindingsPreserveRowOccurrencesRegardlessOfKeys() {
        String schema = "fkgraphidentity";
        String fk = "ALTER TABLE fkgraphidentity.children ADD CONSTRAINT buyer FOREIGN KEY (pid) REFERENCES fkgraphidentity.parents(id)";
        executeStatements( ( sql, connection ) -> {
            sql.executeUpdate( "CREATE SCHEMA " + schema );
            try {
                sql.executeUpdate( "CREATE TABLE fkgraphidentity.orders (id INTEGER PRIMARY KEY, quantity INTEGER)" );
                sql.executeUpdate( "CREATE TABLE fkgraphidentity.parents (id INTEGER PRIMARY KEY)" );
                sql.executeUpdate( "CREATE TABLE fkgraphidentity.children (row_id INTEGER PRIMARY KEY, pid INTEGER, note VARCHAR(8))" );
                sql.executeUpdate( "INSERT INTO fkgraphidentity.orders VALUES (90,2)" );
                sql.executeUpdate( "INSERT INTO fkgraphidentity.parents VALUES (1)" );
                sql.executeUpdate( "INSERT INTO fkgraphidentity.children VALUES (7,1,NULL),(9,1,NULL)" );

                String repeated = "MATCH (o:orders), (o:orders) RETURN count(*)";
                String successive = "MATCH (o:orders) MATCH (o:orders) RETURN count(*)";
                assertEquals( 1, cypher( schema, repeated ).scalarCount() );
                assertEquals( 1, cypher( schema, successive ).scalarCount() );
                sql.executeUpdate( fk );
                assertEquals( 1, cypher( schema, repeated ).scalarCount() );
                assertEquals( 1, cypher( schema, successive ).scalarCount() );

                // Two physically distinct rows become identical, including their null property.
                sql.executeUpdate( "ALTER TABLE fkgraphidentity.children DROP PRIMARY KEY" );
                sql.executeUpdate( "ALTER TABLE fkgraphidentity.children DROP COLUMN row_id" );
                var nodes = cypher( schema, "MATCH (c:children) RETURN c" ).rows;
                assertEquals( 2, nodes.size() );
                assertEquals( 2, nodes.stream().map( row -> row.get( 0 ).asNode().id ).distinct().count() );
                assertEquals( 2, cypher( schema, "MATCH (:children)-[:buyer]->(:parents) RETURN count(*)" ).scalarCount() );
                assertEquals( 2, cypher( schema, "MATCH (c:children), (c)-[:buyer]->(:parents) RETURN count(*)" ).scalarCount() );
                assertEquals( 0, cypher( schema, "MATCH (c:CHILDREN) RETURN count(*)" ).scalarCount() );
                assertEquals( 0, cypher( schema, "MATCH (:CHILDREN)-[:buyer]->(:parents) RETURN count(*)" ).scalarCount() );

                sql.executeUpdate( "ALTER TABLE fkgraphidentity.children DROP CONSTRAINT buyer" );
                assertEquals( 1, cypher( schema, repeated ).scalarCount() );
                assertEquals( 1, cypher( schema, successive ).scalarCount() );
                assertEquals( 2, cypher( schema, "MATCH (c:children) MATCH (c:children) RETURN count(*)" ).scalarCount() );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS fkgraphidentity.children" );
                sql.executeUpdate( "DROP SCHEMA " + schema );
            }
        } );
    }


    @Test
    void unenforcedKeysPreserveNodeAndEdgeOccurrencesAcrossMatchBindings() {
        String schema = "fkgraphbag";
        boolean enforce = RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.getBoolean();
        boolean prune = RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS.getBoolean();
        boolean elide = RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION.getBoolean();
        try {
            RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( false );
            RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS.setBoolean( true );
            executeStatements( ( sql, connection ) -> {
                sql.executeUpdate( "CREATE SCHEMA " + schema );
                try {
                    sql.executeUpdate( "CREATE TABLE fkgraphbag.parents (id INTEGER PRIMARY KEY, tag INTEGER)" );
                    sql.executeUpdate( "CREATE TABLE fkgraphbag.children (id INTEGER PRIMARY KEY, pid INTEGER, qty INTEGER)" );
                    sql.executeUpdate( "ALTER TABLE fkgraphbag.children ADD CONSTRAINT buyer FOREIGN KEY(pid) REFERENCES fkgraphbag.parents(id)" );
                    sql.executeUpdate( "INSERT INTO fkgraphbag.parents VALUES (1,11),(1,12)" );
                    sql.executeUpdate( "INSERT INTO fkgraphbag.children VALUES (7,1,51),(7,1,52),(7,1,51)" );
                    var expected = idPairs( sql, "SELECT c.qty,p.tag FROM fkgraphbag.children c JOIN fkgraphbag.parents p ON c.pid=p.id" );
                    assertEquals( 6, expected.size() );
                    var nodes = cypher( schema, "MATCH (c:children) RETURN c" ).rows;
                    assertEquals( 3, nodes.size() );
                    assertEquals( 3, nodes.stream().map( row -> row.get( 0 ).asNode().id ).distinct().count() );
                    String path = "(c:children)-[:buyer]->(p:parents)";
                    assertEquals( expected, cypher( schema, "MATCH " + path + " RETURN c.qty,p.tag" ).integerRows() );
                    assertEquals( expected, cypher( schema, "MATCH (c:children), " + path + " RETURN c.qty,p.tag" ).integerRows() );
                    assertEquals( expected, cypher( schema, "MATCH (c:children) MATCH " + path + " RETURN c.qty,p.tag" ).integerRows() );
                    for ( boolean materialize : List.of( true, false ) ) {
                        RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION.setBoolean( !materialize );
                        // Projection of a scalar alone may trim the input, but carrying c into the
                        // second MATCH exposes its identity and therefore requires all its properties.
                        var scalar = cypher( schema, "MATCH (c:children {id:7}) RETURN c.qty" );
                        assertEquals( materialize, scalar.plan.contains( "E_FOREIGN_KEY_GRAPH" ), scalar.plan );
                        assertEquals( ImmutableMultiset.of( List.of( 51 ), List.of( 51 ), List.of( 52 ) ), scalar.integerRows() );
                        assertEquals( expected, cypher( schema, "MATCH (c:children {id:7}) WITH c,c.qty AS qty MATCH "
                                + path + " RETURN qty,p.tag" ).integerRows() );
                    }
                } finally {
                    sql.executeUpdate( "DROP TABLE IF EXISTS fkgraphbag.children" );
                    sql.executeUpdate( "DROP SCHEMA " + schema );
                }
            } );
        } finally {
            RuntimeConfig.CROSS_MODEL_ELIDE_GRAPH_MATERIALIZATION.setBoolean( elide );
            RuntimeConfig.CROSS_MODEL_PRUNE_TABLE_COLUMNS.setBoolean( prune );
            RuntimeConfig.UNIQUE_CONSTRAINT_ENFORCEMENT.setBoolean( enforce );
        }
    }


    @Test
    void preparedGraphReadsStartANewOccurrenceScopeOnEveryExecution() {
        String schema = "fkprepared";
        executeStatements( ( sql, connection ) -> {
            sql.executeUpdate( "CREATE SCHEMA " + schema );
            try {
                sql.executeUpdate( "CREATE TABLE fkprepared.orders (id INTEGER PRIMARY KEY, qty INTEGER)" );
                sql.executeUpdate( "INSERT INTO fkprepared.orders VALUES (7,50)" );
                sql.executeUpdate( "ALTER TABLE fkprepared.orders DROP PRIMARY KEY" );
                try ( var jdbc = new TestHelper.JdbcConnection( false ); var update = jdbc.getConnection().createStatement();
                        var query = jdbc.getConnection().unwrap( PolyConnection.class ).createPolyStatement() ) {
                    query.prepareNamed( schema, "cypher", "MATCH (o:orders), (o:orders) RETURN id(o),o.qty" );
                    var first = query.executePrepared( Map.of() ).unwrap( RelationalResult.class ).iterator();
                    var row = first.next();
                    String id = row.getValue( 0 ).asString();
                    assertEquals( 50, row.getValue( 1 ).asLong() );
                    assertFalse( first.hasNext() );

                    var again = query.executePrepared( Map.of() ).unwrap( RelationalResult.class ).iterator();
                    assertNotEquals( id, again.next().getValue( 0 ).asString() );
                    assertFalse( again.hasNext() );
                    assertEquals( 1, update.executeUpdate( "UPDATE fkprepared.orders SET qty=51 WHERE id=7" ) );
                    var updated = query.executePrepared( Map.of() ).unwrap( RelationalResult.class ).iterator();
                    assertEquals( 51, updated.next().getValue( 1 ).asLong() );
                    assertFalse( updated.hasNext() );
                    jdbc.getConnection().rollback();
                }
            } finally {
                sql.executeUpdate( "DROP SCHEMA " + schema );
            }
        } );
    }


    @Test
    void textAndReorderedCompositeColumnsAgreeWithSqlAcrossLayouts() {
        String schema = "fkgraphtext";
        String store = "fkgraphtextstore";
        String second = "fkgraphtextsecond";
        executeStatements( ( sql, connection ) -> {
            TestHelper.addHsqldb( store, sql );
            TestHelper.addHsqldb( second, sql );
            sql.executeUpdate( "CREATE SCHEMA " + schema );
            try {
                sql.executeUpdate( "CREATE TABLE fkgraphtext.buyers (id INTEGER PRIMARY KEY, region INTEGER NOT NULL,"
                        + " code VARCHAR(16) NOT NULL COLLATE CASE INSENSITIVE) ON STORE " + store );

                sql.executeUpdate( "CREATE TABLE fkgraphtext.purchases (id INTEGER PRIMARY KEY, region INTEGER, code VARCHAR(16) COLLATE CASE INSENSITIVE) ON STORE " + store );
                sql.executeUpdate( "INSERT INTO fkgraphtext.buyers VALUES (1,7,'Alice'), (2,7,'Bob')" );
                sql.executeUpdate( "INSERT INTO fkgraphtext.purchases VALUES (11,7,'Alice'), (12,7,'alice'), (13,7,'Bob'), (14,7,NULL), (15,7,'Bob '), (16,8,'Bob'), (17,NULL,'Bob'), (18,7,'Bob')" );
                sql.executeUpdate( "ALTER TABLE fkgraphtext.buyers ADD INDEX ix_nonunique ON (region,code) ON STORE " + store );
                assertThrows( SQLException.class, () -> sql.executeUpdate( "ALTER TABLE fkgraphtext.purchases ADD CONSTRAINT buyer FOREIGN KEY (code,region) REFERENCES fkgraphtext.buyers(code,region)" ) );
                sql.executeUpdate( "ALTER TABLE fkgraphtext.buyers ADD CONSTRAINT uq_buyer UNIQUE (region,code)" );
                // The referenced column order differs from the backing unique key, including the component types.
                sql.executeUpdate( "ALTER TABLE fkgraphtext.purchases ADD CONSTRAINT buyer FOREIGN KEY (code,region) REFERENCES fkgraphtext.buyers(code,region)" );
                connection.commit();
                String join = "SELECT p.id,b.id FROM fkgraphtext.purchases p JOIN fkgraphtext.buyers b ON p.code=b.code AND p.region=b.region";
                String query = "MATCH (p:purchases)-[:buyer]->(b:buyers) RETURN p.id,b.id";
                var expected = ImmutableMultiset.of( List.of( 11, 1 ), List.of( 12, 1 ), List.of( 13, 2 ), List.of( 18, 2 ) );
                assertEquals( expected, idPairs( sql, join ) );
                assertEquals( expected, cypher( schema, query ).integerRows() );
                sql.executeUpdate( "ALTER TABLE fkgraphtext.purchases ADD PLACEMENT ON STORE " + second );
                sql.executeUpdate( "ALTER TABLE fkgraphtext.purchases DROP PLACEMENT ON STORE " + store );
                sql.executeUpdate( "ALTER TABLE fkgraphtext.purchases ADD INDEX idx_key ON (code,region) ON STORE " + second );
                connection.commit();
                assertEquals( expected, idPairs( sql, join ) );
                assertEquals( expected, replay( cypher( schema, query ) ).integerRows() );
                assertEquals( expected, replay( executeQuery( schema, "sql", join ) ).integerRows() );
                assertThrows( SQLException.class, () -> sql.executeUpdate( "ALTER TABLE fkgraphtext.buyers DROP CONSTRAINT uq_buyer" ) );
                assertEquals( expected, cypher( schema, query ).integerRows() );
                sql.executeUpdate( "ALTER TABLE fkgraphtext.purchases DROP CONSTRAINT buyer" );
                connection.commit();
                assertEquals( 0, cypher( schema, query ).rows.size() );
                var catalog = Catalog.snapshot().rel();
                var buyers = catalog.getTable( schema, "buyers" ).orElseThrow();
                var purchases = catalog.getTable( schema, "purchases" ).orElseThrow();
                assertTrue( catalog.getConstraint( buyers.id, "uq_buyer" ).isPresent() );
                assertTrue( catalog.getPrimaryKey( buyers.primaryKey ).isPresent() );
                assertTrue( catalog.getIndexes( purchases.id, false ).stream().anyMatch( idx -> idx.name.equals( "idx_key" ) ) );
                sql.executeUpdate( "ALTER TABLE fkgraphtext.buyers DROP CONSTRAINT uq_buyer" );
                sql.executeUpdate( "ALTER TABLE fkgraphtext.buyers ADD UNIQUE INDEX ix_unique ON (region,code) ON STORE " + store );
                sql.executeUpdate( "ALTER TABLE fkgraphtext.purchases ADD CONSTRAINT buyer_by_index FOREIGN KEY (code,region) REFERENCES fkgraphtext.buyers(code,region)" );
                assertThrows( SQLException.class, () -> sql.executeUpdate( "ALTER TABLE fkgraphtext.buyers DROP INDEX ix_unique" ) );
                assertEquals( expected, cypher( schema, query.replace( ":buyer]", ":buyer_by_index]" ) ).integerRows() );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS fkgraphtext.purchases" );
                sql.executeUpdate( "DROP SCHEMA fkgraphtext" );
                TestHelper.dropAdapter( second, sql );
                TestHelper.dropAdapter( store, sql );
            }
        } );
    }


    @ParameterizedTest
    @ValueSource(strings = { "CASE SENSITIVE", "CASE INSENSITIVE" })
    void textForeignKeysFollowDeclaredCollationAcrossPlacements( String collation ) {
        String schema = "fkgraphadapter";
        String destination = "fkgraphadaptersecond";
        boolean caseSensitive = collation.equals( "CASE SENSITIVE" );
        executeStatements( ( sql, connection ) -> {
            TestHelper.addHsqldb( destination, sql );
            sql.executeUpdate( "CREATE SCHEMA " + schema );
            try {
                // hsqldb is the registered name of the selected bootstrap store in every adapter job.
                sql.executeUpdate( "CREATE TABLE fkgraphadapter.buyers (id INTEGER PRIMARY KEY, region INTEGER NOT NULL, code VARCHAR(16) NOT NULL COLLATE " + collation + ") ON STORE hsqldb" );
                sql.executeUpdate( "CREATE TABLE fkgraphadapter.purchases (id INTEGER PRIMARY KEY, region INTEGER, code VARCHAR(16) COLLATE " + collation + ") ON STORE hsqldb" );
                sql.executeUpdate( "INSERT INTO fkgraphadapter.buyers VALUES (1,7,'Alice'),(2,7,'Bob')" );
                sql.executeUpdate( "INSERT INTO fkgraphadapter.purchases VALUES (11,7,'Alice'),(12,7,'alice'),(13,7,'Bob'),(14,7,NULL),(15,7,'Bob '),(16,8,'Bob'),(17,NULL,'Alice')" );
                sql.executeUpdate( "ALTER TABLE fkgraphadapter.buyers ADD CONSTRAINT uq_buyer UNIQUE (region,code)" );
                sql.executeUpdate( "ALTER TABLE fkgraphadapter.purchases ADD CONSTRAINT buyer FOREIGN KEY (code,region) REFERENCES fkgraphadapter.buyers(code,region)" );
                connection.commit();
                assertTextKeyComparisons( sql, schema, caseSensitive, "co-located" );

                sql.executeUpdate( "ALTER TABLE fkgraphadapter.purchases ADD PLACEMENT ON STORE " + destination );
                sql.executeUpdate( "ALTER TABLE fkgraphadapter.purchases DROP PLACEMENT ON STORE hsqldb" );
                connection.commit();
                assertTextKeyComparisons( sql, schema, caseSensitive, "separate" );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS fkgraphadapter.purchases" );
                sql.executeUpdate( "DROP SCHEMA " + schema );
                TestHelper.dropAdapter( destination, sql );
            }
        } );
    }


    private static void assertTextKeyComparisons( Statement sql, String schema, boolean caseSensitive, String layout ) {
        String from = " FROM " + schema + ".purchases p JOIN " + schema + ".buyers b ON ";
        String keys = "p.code=b.code AND p.region=b.region";
        String join = "SELECT p.id,b.id" + from + keys;
        String derived = "SELECT p.id,b.id FROM (SELECT id,region,CAST(code AS VARCHAR(24)) AS buyer_code FROM " + schema + ".purchases) p,"
                + " (SELECT id,region,code AS customer_code FROM " + schema + ".buyers) b WHERE b.customer_code=p.buyer_code AND b.region=p.region";
        String projected = "SELECT p.code,b.code,p.code=b.code" + from + keys + " WHERE p.id=12";
        String pure = "SELECT p.id,b.id" + from + "p.code=b.code WHERE p.region=7";
        String traversal = "MATCH (p:purchases)-[:buyer]->(b:buyers) RETURN p.id,b.id";
        var expected = caseSensitive
                ? ImmutableMultiset.of( List.of( 11, 1 ), List.of( 13, 2 ) )
                : ImmutableMultiset.of( List.of( 11, 1 ), List.of( 12, 1 ), List.of( 13, 2 ) );
        var filtered = caseSensitive ? ImmutableMultiset.of() : ImmutableMultiset.of( List.of( 12, 1 ) );
        var filterOnBuyer = caseSensitive ? ImmutableMultiset.of() : ImmutableMultiset.of( List.of( 11, 1 ), List.of( 12, 1 ) );
        List<Object[]> caseVariant = caseSensitive ? List.of() : List.<Object[]>of( new Object[]{ "alice", "Alice", true } );
        assertAll( layout,
                () -> assertEquals( expected, idPairs( sql, join ) ),
                () -> assertEquals( filtered, idPairs( sql, join + " WHERE p.id=12 AND p.code='alice'" ) ),
                () -> assertEquals( filterOnBuyer, idPairs( sql, join + " WHERE b.code='alice'" ) ),
                () -> assertTextHashJoin( schema, derived, 2, caseSensitive, expected ),
                () -> assertTextHashJoin( schema, pure, 1, caseSensitive, expected ),
                () -> assertEquals( expected, idPairs( sql, "SELECT p.id,b.id" + from + "p.code IS NOT DISTINCT FROM b.code AND p.region=b.region" ) ),
                () -> TestHelper.checkResultSet( sql.executeQuery( projected ), caseVariant ),
                () -> assertEquals( expected, cypher( schema, traversal ).integerRows() ) );
    }


    private static void assertTextHashJoin( String schema, String sql, int keyCount, boolean caseSensitive, ImmutableMultiset<List<Integer>> expected ) {
        Result result = executeQuery( schema, "sql", sql );
        assertEquals( expected, result.integerRows() );
        AlgNode node = result.physical;
        while ( node.getInputs().size() == 1 ) {
            node = node.getInput( 0 );
        }
        var join = assertInstanceOf( EnumerableJoin.class, node, result.plan );
        assertEquals( keyCount, join.leftKeys.size(), result.plan );
        assertEquals( keyCount, join.rightKeys.size(), result.plan );
        for ( AlgNode input : join.getInputs() ) {
            assertEquals( !caseSensitive, input.buildPolyAlgebra( "" ).contains( "CASE_INSENSITIVE_KEY(" ), result.plan );
        }
    }


    @Test
    void mixedTextKeyCollationsRequireAgreementInBothDirections() {
        String schema = "fkgraphmixed";
        executeStatements( ( sql, connection ) -> {
            sql.executeUpdate( "CREATE SCHEMA " + schema );
            try {
                sql.executeUpdate( "CREATE TABLE fkgraphmixed.buyers (id INTEGER PRIMARY KEY, cs VARCHAR(16) NOT NULL COLLATE CASE SENSITIVE,"
                        + " ci VARCHAR(16) NOT NULL COLLATE CASE INSENSITIVE)" );
                sql.executeUpdate( "CREATE TABLE fkgraphmixed.purchases (id INTEGER PRIMARY KEY, cs VARCHAR(16) COLLATE CASE SENSITIVE,"
                        + " ci VARCHAR(16) COLLATE CASE INSENSITIVE)" );
                sql.executeUpdate( "INSERT INTO fkgraphmixed.buyers VALUES (1,'Alice','Alice')" );
                sql.executeUpdate( "INSERT INTO fkgraphmixed.purchases VALUES (11,'Alice','Alice'),(12,'alice','alice'),(13,'Alice ','Alice '),(14,NULL,NULL),(15,'Alice','alice'),(16,'alice','Alice')" );
                sql.executeUpdate( "ALTER TABLE fkgraphmixed.buyers ADD CONSTRAINT uq_cs UNIQUE (cs)" );
                sql.executeUpdate( "ALTER TABLE fkgraphmixed.buyers ADD CONSTRAINT uq_ci UNIQUE (ci)" );
                sql.executeUpdate( "ALTER TABLE fkgraphmixed.buyers ADD CONSTRAINT uq_pair UNIQUE (cs,ci)" );
                sql.executeUpdate( "ALTER TABLE fkgraphmixed.purchases ADD CONSTRAINT sensitive_target FOREIGN KEY (ci) REFERENCES fkgraphmixed.buyers(cs)" );
                sql.executeUpdate( "ALTER TABLE fkgraphmixed.purchases ADD CONSTRAINT insensitive_target FOREIGN KEY (cs) REFERENCES fkgraphmixed.buyers(ci)" );
                sql.executeUpdate( "ALTER TABLE fkgraphmixed.purchases ADD CONSTRAINT per_component FOREIGN KEY (cs,ci) REFERENCES fkgraphmixed.buyers(cs,ci)" );
                connection.commit();
                var exactCs = ImmutableMultiset.of( List.of( 11, 1 ), List.of( 15, 1 ) );
                var exactCi = ImmutableMultiset.of( List.of( 11, 1 ), List.of( 16, 1 ) );
                String join = "SELECT p.id,b.id FROM fkgraphmixed.purchases p JOIN fkgraphmixed.buyers b ON ";
                for ( String comparison : List.of( "p.cs=b.ci", "b.ci=p.cs", "p.cs=b.cs AND p.ci=b.ci" ) ) {
                    assertEquals( exactCs, idPairs( sql, join + comparison ), comparison );
                }
                for ( String comparison : List.of( "p.ci=b.cs", "b.cs=p.ci" ) ) {
                    assertEquals( exactCi, idPairs( sql, join + comparison ), comparison );
                }
                String correlated = "SELECT b.id,b.id FROM (SELECT id,cs AS tag FROM fkgraphmixed.buyers) b "
                        + "WHERE EXISTS (SELECT 1 FROM (SELECT ci AS tag FROM fkgraphmixed.purchases WHERE id=12) p WHERE p.tag=b.tag)";
                assertTrue( idPairs( sql, correlated ).isEmpty(), "The outer alias retains its case-sensitive declaration" );
                for ( String edge : List.of( "insensitive_target", "per_component" ) ) {
                    assertEquals( exactCs, cypher( schema, "MATCH (p:purchases)-[:" + edge + "]->(b:buyers) RETURN p.id,b.id" ).integerRows(), edge );
                }
                assertEquals( exactCi, cypher( schema, "MATCH (p:purchases)-[:sensitive_target]->(b:buyers) RETURN p.id,b.id" ).integerRows() );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS fkgraphmixed.purchases" );
                sql.executeUpdate( "DROP SCHEMA " + schema );
            }
        } );
    }


    @Test
    void floatingPointKeysAgreeWithTheSqlJoin() {
        String schema = "fkgraphfloat";
        String store = "fkgraphfloatstore";
        executeStatements( ( sql, connection ) -> {
            TestHelper.addHsqldb( store, sql );
            sql.executeUpdate( "CREATE SCHEMA " + schema );
            try {
                sql.executeUpdate( "CREATE TABLE fkgraphfloat.prices (id INTEGER PRIMARY KEY, amount DOUBLE NOT NULL) ON STORE " + store );
                sql.executeUpdate( "ALTER TABLE fkgraphfloat.prices ADD CONSTRAINT amount_key UNIQUE (amount)" );
                sql.executeUpdate( "CREATE TABLE fkgraphfloat.lines (id INTEGER PRIMARY KEY, amount DOUBLE) ON STORE " + store );
                double[] amounts = { 12.5, 0.0, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, Double.NaN };
                try ( var prices = connection.prepareStatement( "INSERT INTO fkgraphfloat.prices VALUES (?,?)" );
                        var lines = connection.prepareStatement( "INSERT INTO fkgraphfloat.lines VALUES (?,?)" ) ) {
                    for ( int i = 0; i < amounts.length; i++ ) {
                        prices.setInt( 1, i + 1 );
                        prices.setDouble( 2, amounts[i] );
                        prices.executeUpdate();
                        lines.setInt( 1, i + 11 );
                        lines.setDouble( 2, i == 1 ? -0.0 : amounts[i] );
                        lines.executeUpdate();
                    }
                }
                sql.executeUpdate( "ALTER TABLE fkgraphfloat.lines ADD CONSTRAINT price FOREIGN KEY (amount) REFERENCES fkgraphfloat.prices(amount)" );
                connection.commit();
                var sqlRows = idPairs( sql, "SELECT l.id,p.id FROM fkgraphfloat.lines l JOIN fkgraphfloat.prices p ON l.amount=p.amount" );
                assertEquals( ImmutableMultiset.of( List.of( 11, 1 ), List.of( 13, 3 ), List.of( 14, 4 ), List.of( 15, 5 ) ), sqlRows );
                assertEquals( sqlRows, cypher( schema, "MATCH (l:lines)-[:price]->(p:prices) RETURN l.id,p.id" ).integerRows() );
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS fkgraphfloat.lines" );
                sql.executeUpdate( "DROP SCHEMA fkgraphfloat" );
                TestHelper.dropAdapter( store, sql );
            }
        } );
    }


    private static ImmutableMultiset<List<Integer>> idPairs( Statement sql, String query ) throws SQLException {
        ImmutableMultiset.Builder<List<Integer>> rows = ImmutableMultiset.builder();
        try ( var result = sql.executeQuery( query ) ) {
            while ( result.next() ) {
                rows.add( List.of( result.getInt( 1 ), result.getInt( 2 ) ) );
            }
        }
        return rows.build();
    }


    private static void assertMapping( Statement sql ) throws Exception {
        var expected = ImmutableMultiset.of( List.of( 1, 10, 1, 2 ), List.of( 2, 10, 2, 1 ), List.of( 3, 20, 2, 4 ) );
        var actual = cypher( PATTERN );
        assertEquals( expected, actual.integerRows() );
        assertTrue( actual.plan.contains( "E_FOREIGN_KEY_GRAPH" ), actual.plan );
        ImmutableMultiset.Builder<List<Integer>> joined = ImmutableMultiset.builder();
        try ( var result = sql.executeQuery( "SELECT o.order_id,c.region,c.user_id,o.quantity FROM " + ORDERS + " o JOIN " + CUSTOMERS
                + " c ON o.region=c.region AND o.user_id=c.user_id" ) ) {
            while ( result.next() ) {
                joined.add( List.of( result.getInt( 1 ), result.getInt( 2 ), result.getInt( 3 ), result.getInt( 4 ) ) );
            }
        }
        assertEquals( joined.build(), actual.integerRows() );
        assertEquals( 0, cypher( "MATCH ()-[:remote_buyer]->() RETURN count(*)" ).scalarCount() );
        assertEquals( 0, cypher( "MATCH (:customers)-[:placed_by]->(:orders) RETURN count(*)" ).scalarCount() );
        assertEquals( 3, cypher( "MATCH (:customers)<-[:placed_by]-(:orders) RETURN count(*)" ).scalarCount() );
        assertEquals( 3, cypher( "MATCH (:orders)-[:placed_by]->() RETURN count(*)" ).scalarCount() );
        assertEquals( 4, cypher( "MATCH ()-[r]->() RETURN count(r)" ).scalarCount() );
        assertEquals( 3, cypher( "MATCH (n:isolated), (o:orders)-[:placed_by]->(c:customers) RETURN count(*)" ).scalarCount() );
        assertIndependentNodeBindings();
        assertFalse( actual.plan.contains( "isolated" ), actual.plan );
        assertEquals( ImmutableMultiset.of( List.of( 2, 10, 2 ) ),
                cypher( "MATCH (o:orders)-[:alternate]->(c:customers) RETURN o.order_id,c.region,c.user_id" ).integerRows() );
        var nodes = cypher( "MATCH (o:orders) RETURN o" );
        assertEquals( 4, nodes.rows.size(), "Rows with a partial NULL foreign key remain nodes" );
        assertTrue( nodes.plan.contains( "nodesOnly=true" ), nodes.plan );
        assertEquals( 3, cypher( "MATCH (o:orders), (o)-[:placed_by]->(c:customers) RETURN count(*)" ).scalarCount() );
    }


    private static void assertIndependentNodeBindings() {
        // Statement-local node IDs change between queries. Labels and properties identify each of the nine fixture rows.
        String projection = " RETURN labels(n), properties(n)";
        var allNodes = cypher( "MATCH (n)" + projection ).rows;
        assertEquals( 9, allNodes.size() );
        var expected = ImmutableMultiset.<List<PolyValue>>builder();
        allNodes.forEach( node -> expected.addCopies( node, 3 ) ); // one copy per placed_by edge
        var joined = cypher( "MATCH (n), (:orders)-[:placed_by]->(:customers)" + projection );
        assertEquals( expected.build(), ImmutableMultiset.copyOf( joined.rows ) );
        assertEquals( 27, cypher( "MATCH (n), ()-[:placed_by]->() RETURN count(*)" ).scalarCount() );
        assertEquals( 9, cypher( "MATCH (:orders {order_id:1})-[:placed_by]->(:customers) MATCH (n) RETURN count(*)" ).scalarCount() );
    }


    private record Result( List<List<PolyValue>> rows, String plan, AlgNode physical ) {

        ImmutableMultiset<List<Integer>> integerRows() {
            return rows.stream().map( row -> row.stream().map( value -> value.asNumber().IntValue() ).toList() )
                    .collect( ImmutableMultiset.toImmutableMultiset() );
        }


        int scalarCount() {
            return rows.get( 0 ).get( 0 ).asNumber().IntValue();
        }
    }


    private static Result replay( Result original ) throws Exception {
        var tx = TestHelper.getInstance().getTransaction();
        try {
            var statement = tx.createStatement();
            var root = PolyPlanBuilder.buildFromPolyAlg( original.plan, PlanType.PHYSICAL, statement );
            assertEquals( original.plan, root.alg.buildPolyAlgebra( "" ) );
            var physical = statement.getQueryProcessor().prepareQuery( root, true, true, false );
            var rows = physical.execute( statement, -1 ).getAllRowsAndClose();
            tx.commit();
            return new Result( rows, original.plan, root.alg );
        } finally {
            if ( tx.isActive() ) {
                tx.rollback( "Replay did not complete" );
            }
        }
    }


    private static void assertWholeGraph( Result result ) {
        assertTrue( result.plan.contains( "E_FOREIGN_KEY_GRAPH" ), result.plan );
        var graph = result.rows.get( 0 ).get( 0 ).asGraph();
        // Compare directed endpoints by relational keys, since a new statement owns new graph-element IDs.
        assertEquals( 9, graph.getNodes().size() );
        var endpoints = graph.getEdges().values().stream().map( edge -> List.of( edge.labels.get( 0 ).value,
                graph.getNodes().get( edge.left ).properties.get( PolyString.of( "order_id" ) ).toJava(),
                graph.getNodes().get( edge.right ).properties.get( PolyString.of( "region" ) ).toJava(),
                graph.getNodes().get( edge.right ).properties.get( PolyString.of( "user_id" ) ).toJava() ) )
                .collect( ImmutableMultiset.toImmutableMultiset() );
        assertEquals( ImmutableMultiset.of( List.of( "placed_by", 1, 10, 1 ), List.of( "placed_by", 2, 10, 2 ),
                List.of( "placed_by", 3, 20, 2 ), List.of( "alternate", 2, 10, 2 ) ), endpoints );
    }


    @Test
    void changesToDeclaredCollationsRebindSqlAndCypherKeys() {
        String schema = "fkcollationchange";
        String sqlJoin = "SELECT c.id,p.id FROM fkcollationchange.children c JOIN fkcollationchange.parents p ON c.code=p.code";
        String traversal = "MATCH (c:children)-[:buyer]->(p:parents) RETURN c.id,p.id";
        executeStatements( ( sql, connection ) -> {
            sql.executeUpdate( "CREATE SCHEMA " + schema );
            try {
                sql.executeUpdate( "CREATE TABLE fkcollationchange.parents (id INTEGER PRIMARY KEY, code VARCHAR(16) NOT NULL COLLATE CASE INSENSITIVE)" );
                sql.executeUpdate( "CREATE TABLE fkcollationchange.children (id INTEGER PRIMARY KEY, code VARCHAR(16) COLLATE CASE INSENSITIVE)" );
                sql.executeUpdate( "INSERT INTO fkcollationchange.parents VALUES (1,'Alice')" );
                sql.executeUpdate( "INSERT INTO fkcollationchange.children VALUES (11,'Alice'),(12,'alice')" );
                sql.executeUpdate( "ALTER TABLE fkcollationchange.parents ADD CONSTRAINT uq_code UNIQUE (code)" );
                sql.executeUpdate( "ALTER TABLE fkcollationchange.children ADD CONSTRAINT buyer FOREIGN KEY (code) REFERENCES fkcollationchange.parents(code)" );
                connection.commit();

                var folded = ImmutableMultiset.of( List.of( 11, 1 ), List.of( 12, 1 ) );
                var exact = ImmutableMultiset.of( List.of( 11, 1 ) );
                assertEquals( folded, idPairs( sql, sqlJoin ) );
                assertEquals( folded, cypher( schema, traversal ).integerRows() );
                for ( String mode : List.of( "CASE SENSITIVE", "CASE INSENSITIVE" ) ) {
                    for ( String table : List.of( "children", "parents" ) ) {
                        sql.executeUpdate( "ALTER TABLE " + schema + "." + table + " MODIFY COLUMN code SET COLLATION " + mode );
                    }
                    connection.commit();
                    var expected = mode.equals( "CASE SENSITIVE" ) ? exact : folded;
                    assertEquals( expected, idPairs( sql, sqlJoin ), mode );
                    assertEquals( expected, cypher( schema, traversal ).integerRows(), mode );
                }
            } finally {
                sql.executeUpdate( "DROP TABLE IF EXISTS fkcollationchange.children" );
                sql.executeUpdate( "DROP SCHEMA " + schema );
            }
        } );
    }


    @Test
    void joinPreservesTheDeclaredCollationOfMultiOriginUnionColumns() {
        String schema = "fkcollationunion";
        executeStatements( ( sql, connection ) -> {
            sql.executeUpdate( "CREATE SCHEMA " + schema );
            try {
                sql.executeUpdate( "CREATE TABLE fkcollationunion.purchases (pid INTEGER PRIMARY KEY, code VARCHAR(16) COLLATE CASE INSENSITIVE)" );
                sql.executeUpdate( "CREATE TABLE fkcollationunion.buyers (bid INTEGER PRIMARY KEY, code VARCHAR(24) COLLATE CASE INSENSITIVE)" );
                sql.executeUpdate( "INSERT INTO fkcollationunion.purchases VALUES (11,'Alice'),(12,'alice')" );
                sql.executeUpdate( "INSERT INTO fkcollationunion.buyers VALUES (1,'Alice'),(2,'Bob')" );
                connection.commit();
                // Each union derives its code column from both catalog columns.
                String query = "SELECT p.pid,b.bid FROM "
                        + "(SELECT pid,code FROM fkcollationunion.purchases UNION ALL SELECT bid,code FROM fkcollationunion.buyers WHERE bid>1) p "
                        + "JOIN (SELECT bid,code FROM fkcollationunion.buyers UNION ALL SELECT pid,code FROM fkcollationunion.purchases WHERE pid=11) b "
                        + "ON p.code=b.code";
                assertEquals( ImmutableMultiset.of( List.of( 11, 1 ), List.of( 11, 11 ), List.of( 12, 1 ), List.of( 12, 11 ), List.of( 2, 2 ) ), idPairs( sql, query ) );
            } finally {
                sql.executeUpdate( "DROP SCHEMA " + schema );
            }
        } );
    }


    @Test
    void correlatedAliasesKeepTheOuterKeyCollationInEitherFromPosition() {
        executeStatements( ( sql, connection ) -> {
            sql.executeUpdate( "CREATE SCHEMA fkcorrelated" );
            try {
                sql.executeUpdate( "CREATE TABLE fkcorrelated.purchases (pid INTEGER PRIMARY KEY, code VARCHAR(16) COLLATE CASE INSENSITIVE)" );
                sql.executeUpdate( "CREATE TABLE fkcorrelated.buyers (bid INTEGER PRIMARY KEY, code VARCHAR(24) COLLATE CASE INSENSITIVE)" );
                sql.executeUpdate( "CREATE TABLE fkcorrelated.sellers (sid INTEGER PRIMARY KEY, code VARCHAR(16) COLLATE CASE SENSITIVE)" );
                sql.executeUpdate( "INSERT INTO fkcorrelated.purchases VALUES (11,'Alice'),(12,'alice')" );
                sql.executeUpdate( "INSERT INTO fkcorrelated.buyers VALUES (1,'Alice')" );
                sql.executeUpdate( "INSERT INTO fkcorrelated.sellers VALUES (1,'Alice')" );
                connection.commit();
                String seller = "(SELECT sid,code AS tag FROM fkcorrelated.sellers) q";
                String probe = " WHERE EXISTS (SELECT 1 FROM (SELECT code AS tag FROM fkcorrelated.purchases WHERE pid=12) p WHERE p.tag=q.tag)";
                TestHelper.checkResultSet( sql.executeQuery( "SELECT sid FROM " + seller + probe ), List.of() );
                TestHelper.checkResultSet( sql.executeQuery( "SELECT q.sid FROM (SELECT bid FROM fkcorrelated.buyers WHERE bid=1) f CROSS JOIN " + seller + probe ), List.of() );
                TestHelper.checkResultSet( sql.executeQuery( "SELECT pid FROM (SELECT pid,code AS tag FROM fkcorrelated.purchases WHERE pid=12) q "
                        + "WHERE EXISTS (SELECT 1 FROM (SELECT code AS tag FROM fkcorrelated.sellers) s WHERE s.tag=q.tag)" ), List.of() );
                TestHelper.checkResultSet( sql.executeQuery( "SELECT bid FROM (SELECT bid,code AS tag FROM fkcorrelated.buyers) q" + probe ), List.<Object[]>of( new Object[]{ 1 } ) );
            } finally {
                sql.executeUpdate( "DROP SCHEMA fkcorrelated" );
            }
        } );
    }


    @Test
    void identicallyShapedTablesRetainTheirOwnDeclaredCollations() {
        executeStatements( ( sql, connection ) -> {
            sql.executeUpdate( "CREATE SCHEMA fkcollationshape" );
            try {
                for ( String mode : List.of( "SENSITIVE", "INSENSITIVE" ) ) {
                    String table = "fkcollationshape." + (mode.equals( "SENSITIVE" ) ? "s" : "i");
                    sql.executeUpdate( "CREATE TABLE " + table + " (id INTEGER PRIMARY KEY, code VARCHAR(16) COLLATE CASE " + mode + ")" );
                    sql.executeUpdate( "INSERT INTO " + table + " VALUES (1,'Alice'),(2,'alice')" );
                }
                connection.commit();
                var exact = ImmutableMultiset.of( List.of( 1, 1 ), List.of( 2, 2 ) );
                var folded = ImmutableMultiset.of( List.of( 1, 1 ), List.of( 1, 2 ), List.of( 2, 1 ), List.of( 2, 2 ) );
                String join = "SELECT l.id,r.id FROM fkcollationshape.%s l JOIN fkcollationshape.%s r ON l.code=r.code";
                assertEquals( exact, idPairs( sql, join.formatted( "s", "s" ) ) );
                assertEquals( folded, idPairs( sql, join.formatted( "i", "i" ) ) );
                assertEquals( exact, idPairs( sql, join.formatted( "s", "i" ) ) );
                assertEquals( exact, idPairs( sql, join.formatted( "i", "s" ) ) );
            } finally {
                sql.executeUpdate( "DROP SCHEMA fkcollationshape" );
            }
        } );
    }


    private static Result cypher( String query ) {
        return cypher( SCHEMA, query );
    }


    private static Result cypher( String namespace, String query ) {
        return executeQuery( namespace, "cypher", query );
    }


    private static Result executeQuery( String namespace, String language, String query ) {
        var tx = TestHelper.getInstance().getTransaction();
        try {
            var context = QueryContext.builder().query( query ).language( QueryLanguage.from( language ) )
                    .namespaceId( Catalog.snapshot().getNamespace( namespace ).orElseThrow().id ).origin( "ForeignKeyGraphViewTest" )
                    .transactionManager( tx.getTransactionManager() ).transactions( List.of( tx ) ).batch( -1 ).build();
            var results = LanguageManager.getINSTANCE().anyQuery( context );
            assertEquals( 1, results.size(), query );
            var result = results.get( 0 );
            result.getException().ifPresent( error -> fail( query, error ) );
            var rows = result.getIterator().getAllRowsAndClose();
            var physical = ((PreparedResultImpl<?>) result.getImplementation().getPreparedResult()).getRootAlg();
            String plan = physical.buildPolyAlgebra( "" );
            tx.commit();
            return new Result( rows, plan, physical );
        } finally {
            if ( tx.isActive() ) {
                tx.rollback( "Test did not complete" );
            }
        }
    }

}
