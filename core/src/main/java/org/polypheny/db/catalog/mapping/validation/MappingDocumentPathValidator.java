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

package org.polypheny.db.catalog.mapping.validation;

import java.util.List;
import java.util.Map;

/**
 * Shared path syntax and ancestry checks; callers decide which structural operations are supported.
 */
public final class MappingDocumentPathValidator {

    private MappingDocumentPathValidator() {
    }


    public static void validate( List<String> path, String key, Map<String, String> errors ) {
        if ( path.isEmpty() || path.size() > 32 || path.stream().anyMatch( segment -> segment.isEmpty() || segment.length() > 255
                || segment.indexOf( '\0' ) >= 0 || segment.indexOf( '.' ) >= 0 || segment.matches( "[0-9]+" ) ) || path.get( 0 ).equals( "*" ) ) {
            errors.put( key, "Enter a field path with 1–32 nonempty segments. Use [] to traverse an array." );
        }
    }


    public static boolean prefix( List<String> parent, List<String> child ) {
        return parent.size() < child.size() && child.subList( 0, parent.size() ).equals( parent );
    }


    public static boolean conflicts( List<String> left, List<String> right ) {
        return left.equals( right ) || prefix( left, right ) || prefix( right, left );
    }

}

