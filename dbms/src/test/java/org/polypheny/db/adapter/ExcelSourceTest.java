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

package org.polypheny.db.adapter;

import com.google.common.collect.ImmutableList;
import java.nio.file.Path;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.allocation.AllocationEntity;
import org.polypheny.db.catalog.entity.allocation.AllocationTable;


class ExcelSourceTest {

    private static final String ADAPTER_NAME = "excel_source";
    private static final ImmutableList<Object[]> STAFF = ImmutableList.of(
            new Object[]{ 100, "Fred", "Sales" },
            new Object[]{ 110, "Eric", null },
            new Object[]{ 120, "Wilma", "Marketing" } );


    @BeforeAll
    static void start() {
        TestHelper.getInstance();
    }


    @ParameterizedTest
    @ValueSource(strings = { "xls", "xlsx" })
    void queryFolder( String format ) throws Exception {
        try ( Source ignored = new Source( folder( format ), "" ) ) {
            check( "SELECT * FROM emps_staff ORDER BY empno", STAFF );
            check( "SELECT name FROM emps_staff WHERE empno = 110", ImmutableList.<Object[]>of( new Object[]{ "Eric" } ) );
        }
    }


    @ParameterizedTest
    @ValueSource(strings = { "xls", "xlsx" })
    void queryNamedSheet( String format ) throws Exception {
        try ( Source ignored = new Source( folder( format ), "cities" ) ) {
            check( "SELECT * FROM emps_cities", ImmutableList.<Object[]>of( new Object[]{ 1, "Basel" } ) );
        }
    }


    @ParameterizedTest
    @ValueSource(strings = { "xls", "xlsx" })
    void querySingleFile( String format ) throws Exception {
        try ( Source ignored = new Source( folder( format ).resolve( "emps." + format ), "" ) ) {
            check( "SELECT * FROM emps_staff ORDER BY empno", STAFF );
        }
    }


    @Test
    void queryAfterRestore() throws Exception {
        try ( Source source = new Source( folder( "xlsx" ), "" ) ) {
            source.restore();
            check( "SELECT * FROM emps_staff ORDER BY empno", STAFF );
        }
    }


    private static Path folder( String format ) throws Exception {
        return Path.of( ExcelSourceTest.class.getResource( "excel/" + format ).toURI() );
    }


    private static void check( String query, ImmutableList<Object[]> expected ) throws SQLException {
        try ( JdbcConnection connection = new JdbcConnection( true );
                Statement statement = connection.getConnection().createStatement() ) {
            TestHelper.checkResultSet( statement.executeQuery( query ), expected );
        }
    }


    private static class Source implements AutoCloseable {

        Source( Path path, String sheetName ) throws SQLException {
            TestHelper.executeSQL( "ALTER ADAPTERS ADD \"" + ADAPTER_NAME + "\" USING 'Excel' AS 'Source' WITH "
                    + "'{\"mode\":\"embedded\",\"method\":\"link\",\"directory\":\"\",\"directoryName\":\"" + path + "\",\"sheetName\":\"" + sheetName + "\",\"maxStringLength\":\"255\"}'" );
        }


        void restore() {
            DataSource<?> adapter = AdapterManager.getInstance().getSource( Catalog.snapshot().getAdapter( ADAPTER_NAME ).orElseThrow().id ).orElseThrow();
            AllocationEntity allocation = Catalog.snapshot().alloc().getEntitiesOnAdapter( adapter.getAdapterId() ).orElseThrow().get( 0 );
            adapter.restoreTable( allocation.unwrapOrThrow( AllocationTable.class ), adapter.getCatalog().getPhysicalsFromAllocs( allocation.id ), null );
        }


        @Override
        public void close() throws SQLException {
            TestHelper.executeSQL( "ALTER ADAPTERS DROP \"" + ADAPTER_NAME + "\"" );
        }

    }

}
