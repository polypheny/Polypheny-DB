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

package org.polypheny.db.algebra.mapping;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;


/**
 Contains the runtime operations that apply document mappings to actual documents when a query runs.
 */
public final class DocumentMappingRuntimeFunctions {

    private DocumentMappingRuntimeFunctions() {
    }


    /**
     * Apply filter to implement Include empty documents indication unchecked
     */
    public static PolyBoolean isNotEmpty( PolyValue document ) {
        return PolyBoolean.of( !document.asDocument().isEmpty() );
    }


    public static PolyDocument project( PolyValue source, PolyBoolean entire, PolyList<PolyList<PolyString>> pathsToRemove,
            PolyList<PolyList<PolyString>> targetPaths, PolyString mappingName, PolyValue... fields ) {
        PolyDocument result = entire.value ? copy( source ).asDocument() : PolyDocument.ofDocument( new LinkedHashMap<>() );
        if ( entire.value ) {
            // Configured paths are supplied in parent-first order by the planner.
            for ( var path : pathsToRemove ) {
                remove( result, segments( path ) );
            }
        }
        for ( int i = 0; i < fields.length; i++ ) {
            var value = fields[i].asList();
            if ( !value.isEmpty() && !targetPaths.get( i ).isEmpty() ) {
                write( result, segments( targetPaths.get( i ) ), value.get( 0 ), mappingName.value );
            }
        }
        return result;
    }


    public static Enumerable<PolyValue[]> unwind( Enumerable<PolyValue[]> input, PolyList<PolyString> path, boolean preserveNullAndEmptyArrays ) {
        var segments = segments( path );
        return input.selectMany( row -> {
            var value = DocumentCopyFieldTransformer.copy( row[0], path, PolyList.of() );
            boolean missingOrNull = value.isEmpty() || ScalarConversions.isNull( value.get( 0 ) );
            var values = missingOrNull ? PolyList.of()
                    : value.get( 0 ).isList() ? value.get( 0 ).asList() : PolyList.of( value.get( 0 ) );
            if ( values.isEmpty() ) {
                if ( !preserveNullAndEmptyArrays ) {
                    return Linq4j.emptyEnumerable();
                }
                var document = copy( row[0] ).asDocument();
                if ( !missingOrNull ) {
                    setUnwindValue( document, segments, null, true );
                }
                var preserved = row.clone();
                preserved[0] = document;
                return Linq4j.singletonEnumerable( preserved );
            }
            return new AbstractEnumerable<PolyValue[]>() {
                @Override
                public Enumerator<PolyValue[]> enumerator() {
                    return new Enumerator<>() {
                        private int index = -1;
                        private PolyValue[] current;


                        @Override
                        public PolyValue[] current() {
                            return current;
                        }


                        @Override
                        public boolean moveNext() {
                            if ( ++index >= values.size() ) {
                                current = null;
                                return false;
                            }
                            var document = copy( row[0] ).asDocument();
                            setUnwindValue( document, segments, copy( values.get( index ) ), false );
                            current = row.clone();
                            current[0] = document;
                            return true;
                        }


                        @Override
                        public void reset() {
                            index = -1;
                            current = null;
                        }


                        @Override
                        public void close() {
                            current = null;
                        }
                    };
                }
            };
        } );
    }


    private static void setUnwindValue( PolyDocument document, List<String> path, PolyValue value, boolean remove ) {
        PolyDocument parent = document;
        for ( int i = 0; i < path.size() - 1; i++ ) {
            parent = parent.get( PolyString.of( path.get( i ) ) ).asDocument();
        }
        var key = PolyString.of( path.get( path.size() - 1 ) );
        if ( remove ) {
            parent.remove( key );
        } else {
            parent.put( key, value );
        }
    }


    /**
     * deletes configured source fields from the output document in entire-document mode
     */
    private static void remove( PolyDocument document, List<String> path ) {
        int end = path.size();
        // Remove trailing "*" steps from the path
        while ( end > 0 && path.get( end - 1 ).equals( "*" ) ) {
            end--;
        }
        // Start recursion at path position 0
        remove( document, path.subList( 0, end ), 0 );
    }


    private static void remove( PolyValue current, List<String> path, int offset ) {
        if ( offset >= path.size() || ScalarConversions.isNull( current ) ) {
            return;
        }
        String segment = path.get( offset );
        if ( segment.equals( "*" ) ) {
            if ( current.isList() ) {
                for ( PolyValue element : current.asList() ) {
                    remove( element, path, offset + 1 );
                }
            }
        } else if ( current.isDocument() ) {
            var key = PolyString.of( segment );
            if ( offset == path.size() - 1 ) {
                current.asDocument().remove( key );
            } else {
                remove( current.asDocument().get( key ), path, offset + 1 );
            }
        }
    }


    /**
     * places a rule’s resulting value at its target path in the output document
     */
    private static void write( PolyDocument document, List<String> path, PolyValue value, String mappingName ) {
        write( document, path, 0, value, mappingName );
    }


    private static PolyValue write( PolyValue current, List<String> path, int offset, PolyValue value, String mappingName ) {
        if ( offset == path.size() ) {
            if ( current != null ) {
                throw MappingError.Execution.documentPath( mappingName, path, "The target field already exists." );
            }
            return copy( value );
        }
        if ( path.get( offset ).equals( "*" ) ) {
            if ( ScalarConversions.isNull( value ) ) {
                return current == null ? PolyNull.NULL : current;
            }
            if ( !value.isList() || current != null && !current.isList() ) {
                throw MappingError.Execution.documentPath( mappingName, path, "An array traversal requires an array value and target." );
            }
            var values = value.asList();
            var result = current == null ? PolyList.copyOf( Collections.nCopies( values.size(), null ) ) : current.asList();
            if ( result.size() != values.size() ) {
                throw MappingError.Execution.documentPath( mappingName, path, "Target arrays must have matching lengths." );
            }
            for ( int i = 0; i < values.size(); i++ ) {
                PolyValue element = result.get( i );
                // Keep missing fields distinct from explicit null until the target shape is assembled.
                if ( !ScalarConversions.isNull( values.get( i ) ) && values.get( i ).isDocument() && values.get( i ).asDocument().isUnset ) {
                    if ( element == null ) {
                        result.set( i, offset + 1 < path.size() && !path.get( offset + 1 ).equals( "*" )
                                ? PolyDocument.ofDocument( new LinkedHashMap<>() ) : PolyNull.NULL );
                    }
                    continue;
                }
                if ( offset + 1 < path.size() && ScalarConversions.isNull( values.get( i ) )
                        && element != null && !element.isDocument() && !element.isList() ) {
                    // Preserve null/scalar source elements when restoring a field in an existing array.
                    continue;
                }
                result.set( i, write( element, path, offset + 1, values.get( i ), mappingName ) );
            }
            return result;
        }
        if ( current == null ) {
            current = PolyDocument.ofDocument( new LinkedHashMap<>() );
        }
        if ( !current.isDocument() ) {
            throw MappingError.Execution.documentPath( mappingName, path, "A target parent is not an object." );
        }
        var key = PolyString.of( path.get( offset ) );
        var document = current.asDocument();
        if ( offset == path.size() - 1 && document.containsKey( key ) ) {
            throw MappingError.Execution.documentPath( mappingName, path, "The target field already exists." );
        }
        document.put( key, write( document.get( key ), path, offset + 1, value, mappingName ) );
        return document;
    }


    private static List<String> segments( PolyList<PolyString> path ) {
        return path.stream().map( segment -> segment.value ).toList();
    }

    /**
     * deep-copy helper: creates independent objects and arrays, including their nested contents.
     */
    private static PolyValue copy( PolyValue value ) {
        if ( ScalarConversions.isNull( value ) ) {
            return value;
        }
        if ( value.isDocument() ) {
            // missing field
            if ( value.asDocument().isUnset ) {
                return PolyNull.NULL;
            }
            PolyDocument result = PolyDocument.ofDocument( new LinkedHashMap<>() );
            value.asDocument().forEach( ( key, child ) -> result.put( key, copy( child ) ) );
            return result;
        }
        if ( value.isList() ) {
            return PolyList.copyOf( value.asList().stream().map( DocumentMappingRuntimeFunctions::copy ).toList() );
        }
        return value;
    }

}
