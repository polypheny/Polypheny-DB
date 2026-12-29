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
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.polypheny.db.TestHelper;
import org.polypheny.db.TestHelper.JdbcConnection;


class CsvSourceTest {

    private static final String ADAPTER_NAME = "csv_source";
    private static final String CONTENT = "empno:int,name:string\n100,Fred\n110,Eric\n";

    @TempDir
    Path dir;


    @BeforeAll
    static void start() {
        TestHelper.getInstance();
    }


    @ParameterizedTest
    @ValueSource(strings = { "csv", "data", "measurements" })
    void singleFileIsNamedAfterTheFile( String folder ) throws Exception {
        Path file = Files.createDirectory( dir.resolve( folder ) ).resolve( "linked_emps.csv" );
        Files.writeString( file, CONTENT );
        checkLinked( file );
    }


    @Test
    void singleCompressedFileIsNamedAfterTheFile() throws Exception {
        Path file = dir.resolve( "linked_emps.csv.gz" );
        try ( OutputStream out = new GZIPOutputStream( Files.newOutputStream( file ) ) ) {
            out.write( CONTENT.getBytes( StandardCharsets.UTF_8 ) );
        }
        checkLinked( file );
    }


    @Test
    void folderIsNamedAfterItsFiles() throws IOException, SQLException {
        Files.writeString( dir.resolve( "linked_emps.csv" ), CONTENT );
        checkLinked( dir );
    }


    private static void checkLinked( Path path ) throws SQLException {
        TestHelper.executeSQL( "ALTER ADAPTERS ADD \"" + ADAPTER_NAME + "\" USING 'Csv' AS 'Source' WITH "
                + "'{\"mode\":\"embedded\",\"method\":\"link\",\"directory\":\"\",\"directoryName\":\"" + path + "\",\"maxStringLength\":\"255\"}'" );
        try ( JdbcConnection connection = new JdbcConnection( true );
                Statement statement = connection.getConnection().createStatement() ) {
            TestHelper.checkResultSet(
                    statement.executeQuery( "SELECT * FROM linked_emps ORDER BY empno" ),
                    ImmutableList.of(
                            new Object[]{ 100, "Fred" },
                            new Object[]{ 110, "Eric" } ) );
        } finally {
            TestHelper.executeSQL( "ALTER ADAPTERS DROP \"" + ADAPTER_NAME + "\"" );
        }
    }

}
