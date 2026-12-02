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

import java.util.LinkedHashMap;
import java.util.List;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;


/** Runtime functions used by document mapping projection expressions. */
public final class DocMappingFunctions {

    private DocMappingFunctions() {
    }


    // A zero-element list means missing; a one-element list preserves null and any document/array value.
    public static PolyList<PolyValue> read( PolyValue source, PolyList<PolyString> path, PolyString mappingName ) {
        PolyValue current = source;
        List<String> segments = segments( path );
        for ( String segment : segments ) {
            if ( ScalarConversions.isNull( current ) ) {
                return PolyList.of();
            }
            if ( !current.isDocument() ) {
                throw MappingError.Execution.documentPath( mappingName.value, segments, "Cannot traverse a scalar or array value." );
            }
            PolyString key = PolyString.of( segment );
            if ( !current.asDocument().containsKey( key ) ) {
                return PolyList.of();
            }
            current = current.asDocument().get( key );
        }
        return PolyList.of( current );
    }


    public static PolyDocument project( PolyValue source, PolyBoolean entire, PolyList<PolyList<PolyString>> configuredPaths,
            PolyList<PolyList<PolyString>> targetPaths, PolyString mappingName, PolyValue... fields ) {
        PolyDocument result = entire.value ? copy( source ).asDocument() : PolyDocument.ofDocument( new LinkedHashMap<>() );
        if ( entire.value ) {
            // Configured paths are supplied in parent-first order by the planner.
            for ( var path : configuredPaths ) {
                remove( result, segments( path ), mappingName.value );
            }
        }
        for ( int i = 0; i < fields.length; i++ ) {
            var value = fields[i].asList();
            if ( !value.isEmpty() && !targetPaths.get( i ).isEmpty() ) {
                write( result, segments( targetPaths.get( i ) ), copy( value.get( 0 ) ), mappingName.value );
            }
        }
        return result;
    }


    private static void remove( PolyDocument document, List<String> path, String mappingName ) {
        PolyDocument current = document;
        for ( int i = 0; i < path.size() - 1; i++ ) {
            PolyValue child = current.get( PolyString.of( path.get( i ) ) );
            if ( ScalarConversions.isNull( child ) ) {
                return;
            }
            if ( !child.isDocument() ) {
                throw MappingError.Execution.documentPath( mappingName, path, "Cannot traverse a scalar or array value." );
            }
            current = child.asDocument();
        }
        current.remove( PolyString.of( path.get( path.size() - 1 ) ) );
    }


    private static void write( PolyDocument document, List<String> path, PolyValue value, String mappingName ) {
        PolyDocument current = document;
        for ( int i = 0; i < path.size() - 1; i++ ) {
            PolyString key = PolyString.of( path.get( i ) );
            if ( !current.containsKey( key ) ) {
                current.put( key, PolyDocument.ofDocument( new LinkedHashMap<>() ) );
            }
            PolyValue child = current.get( key );
            if ( child == null || !child.isDocument() ) {
                throw MappingError.Execution.documentPath( mappingName, path, "A target parent is not an object." );
            }
            current = child.asDocument();
        }
        PolyString key = PolyString.of( path.get( path.size() - 1 ) );
        if ( current.containsKey( key ) ) {
            throw MappingError.Execution.documentPath( mappingName, path, "The target field already exists." );
        }
        current.put( key, value );
    }


    private static List<String> segments( PolyList<PolyString> path ) {
        return path.stream().map( segment -> segment.value ).toList();
    }


    private static PolyValue copy( PolyValue value ) {
        if ( ScalarConversions.isNull( value ) ) {
            return value;
        }
        if ( value.isDocument() ) {
            PolyDocument result = PolyDocument.ofDocument( new LinkedHashMap<>() );
            value.asDocument().forEach( ( key, child ) -> result.put( key, copy( child ) ) );
            return result;
        }
        if ( value.isList() ) {
            return PolyList.copyOf( value.asList().stream().map( DocMappingFunctions::copy ).toList() );
        }
        return value;
    }

}
