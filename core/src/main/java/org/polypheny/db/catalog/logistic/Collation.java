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

package org.polypheny.db.catalog.logistic;

import java.util.Arrays;
import lombok.Getter;
import lombok.NonNull;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.config.RuntimeConfig;

@Getter
public enum Collation {
    CASE_SENSITIVE( 1 ),
    CASE_INSENSITIVE( 2 );

    public final int id;


    Collation( int id ) {
        this.id = id;
    }


    public static Collation getById( int id ) {
        return Arrays.stream( values() ).filter( c -> c.id == id ).findAny().orElseThrow( () -> new GenericRuntimeException( "Unknown Collation with id: " + id ) );
    }


    public static Collation parse( @NonNull String str ) {
        if ( str.equalsIgnoreCase( "CASE SENSITIVE" ) ) {
            return Collation.CASE_SENSITIVE;
        } else if ( str.equalsIgnoreCase( "CASE INSENSITIVE" ) ) {
            return Collation.CASE_INSENSITIVE;
        }
        throw new GenericRuntimeException( "Unknown Collation with name: " + str );
    }


    /**
     * A comparison must satisfy both column declarations. An uncollated operand
     * adopts its peer's declaration; two uncollated operands retain exact equality.
     */
    public static Collation forComparison( @Nullable Collation left, @Nullable Collation right ) {
        if ( left == null ) {
            return right == null ? CASE_SENSITIVE : right;
        }
        return right == null || left == right ? left : CASE_SENSITIVE;
    }


    /** Returns a hash key for equality without changing the stored or projected text. */
    public String comparisonKey( String value ) {
        if ( this == CASE_SENSITIVE ) {
            return value;
        }
        // Java's locale-independent equalsIgnoreCase compares simple Unicode case mappings.
        // Folding one code point at a time also retains trailing spaces and supplementary characters.
        StringBuilder key = null;
        for ( int index = 0; index < value.length(); ) {
            int codePoint = value.codePointAt( index );
            int folded = Character.toLowerCase( Character.toUpperCase( codePoint ) );
            if ( folded != codePoint && key == null ) {
                key = new StringBuilder( value.length() ).append( value, 0, index );
            }
            if ( key != null ) {
                key.appendCodePoint( folded );
            }
            index += Character.charCount( codePoint );
        }
        return key == null ? value : key.toString();
    }


    public static Collation getDefaultCollation() {
        return getById( RuntimeConfig.DEFAULT_COLLATION.getInteger() );
    }
}
