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

package org.polypheny.db.adapter.excel;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.LocalDate;
import java.util.List;
import java.util.TimeZone;
import org.apache.poi.hssf.usermodel.HSSFWorkbook;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.Workbook;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.polypheny.db.adapter.excel.ExcelEnumerator.ArrayRowConverter;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.temporal.PolyDate;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;


class ExcelEnumeratorTest {

    @BeforeAll
    static void setMode() {
        if ( PolyphenyHomeDirManager.getMode() == null ) {
            PolyphenyHomeDirManager.setModeAndGetInstance( RunMode.TEST );
        }
    }


    @Test
    void dateCellInUtc() throws Exception {
        checkDateCell( "UTC" );
    }


    @Test
    void dateCellAheadOfUtc() throws Exception {
        checkDateCell( "Europe/Zurich" );
    }


    @Test
    void dateCellBehindUtc() throws Exception {
        checkDateCell( "America/New_York" );
    }


    @Test
    void dateAsText() throws Exception {
        try ( Workbook workbook = new HSSFWorkbook() ) {
            Cell cell = workbook.createSheet().createRow( 0 ).createCell( 0 );
            cell.setCellValue( "17.11.2020" );
            assertEquals( dateOf( 2020, 11, 17 ), convertDate( cell ) );
        }
    }


    private static void checkDateCell( String timeZone ) throws Exception {
        TimeZone old = TimeZone.getDefault();
        TimeZone.setDefault( TimeZone.getTimeZone( timeZone ) );
        try ( Workbook workbook = new HSSFWorkbook() ) {
            Cell cell = workbook.createSheet().createRow( 0 ).createCell( 0 );

            cell.setCellValue( LocalDate.of( 1996, 8, 3 ) );
            assertEquals( dateOf( 1996, 8, 3 ), convertDate( cell ) );

            cell.setCellValue( LocalDate.of( 1965, 2, 5 ) );
            assertEquals( dateOf( 1965, 2, 5 ), convertDate( cell ) );
        } finally {
            TimeZone.setDefault( old );
        }
    }


    private static PolyValue dateOf( int year, int month, int day ) {
        return PolyDate.ofDays( (int) LocalDate.of( year, month, day ).toEpochDay() );
    }


    private static PolyValue convertDate( Cell cell ) {
        return new ArrayRowConverter( List.of( ExcelFieldType.DATE ), new int[]{ 0 } ).convert( ExcelFieldType.DATE, cell );
    }

}
