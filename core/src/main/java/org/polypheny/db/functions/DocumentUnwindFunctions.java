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

package org.polypheny.db.functions;

import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;


/**
 * Contains the runtime implementation of one-level Unwind.
 * It processes actual values when a query executes.
 */
public final class DocumentUnwindFunctions {

    private DocumentUnwindFunctions() {
    }


    /**
     * One-level Unwind
     * @param input supplies rows. Each row’s first value, row[0], contains the document.
     * @param path identifies the array to expand.
     * @return Enumerable<PolyValue[]> Enumerable produces output rows
     */
    public static Enumerable<PolyValue[]> unwind( Enumerable<PolyValue[]> input, String path ) {
        return unwind( input, path, false );
    }


    public static Enumerable<PolyValue[]> unwind( Enumerable<PolyValue[]> input, String path, boolean preserveMissing ) {
        var segments = Arrays.stream( path.split( "\\." ) ).map( PolyString::of ).toList();
        return new AbstractEnumerable<>() {
            @Override
            public Enumerator<PolyValue[]> enumerator() {
                var source = input.enumerator();
                return new Enumerator<>() {
                    private Iterator<? extends PolyValue> elements = Collections.emptyIterator();
                    private PolyValue[] sourceRow;
                    private PolyValue[] current;

                    @Override
                    public PolyValue[] current() {
                        return current;
                    }

                    @Override
                    public boolean moveNext() {
                        while ( true ) {
                            // If elements has another value, construct an output document with that value replacing the selected array
                            if ( elements.hasNext() ) {
                                current = sourceRow.clone();
                                current[0] = replace( sourceRow[0].asDocument(), segments, 0, elements.next() );
                                return true;
                            }
                            if ( !source.moveNext() ) {
                                current = null;
                                return false;
                            }
                            sourceRow = source.current();
                            // Read the selected field
                            var value = MqlFunctions.docQueryValue( sourceRow[0], segments );
                            if ( preserveMissing && value != null && value.isDocument() && value.asDocument().isUnset ) {
                                current = sourceRow.clone();
                                return true;
                            }
                            // Skip missing or null values
                            if ( ScalarConversions.isNull( value ) || value.isDocument() && value.asDocument().isUnset ) {
                                continue;
                            }
                            // iterate the array
                            elements = MqlFunctions.getAsList( value ).iterator();
                        }
                    }

                    @Override
                    public void reset() {
                        source.reset();
                        elements = Collections.emptyIterator();
                        sourceRow = null;
                        current = null;
                    }

                    @Override
                    public void close() {
                        source.close();
                        elements = Collections.emptyIterator();
                        sourceRow = null;
                        current = null;
                    }
                };
            }
        };
    }


    private static PolyDocument replace( PolyDocument source, List<PolyString> path, int offset, PolyValue value ) {
        var result = PolyDocument.ofDocument( new LinkedHashMap<>( source ) );
        var key = path.get( offset );
        result.put( key, offset == path.size() - 1 ? value : replace( source.get( key ).asDocument(), path, offset + 1, value ) );
        return result;
    }

}
