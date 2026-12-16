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

import java.util.ArrayList;
import java.util.List;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;


/**
 * Projects a field or subtree from the original input.
 * Supplies a default for a missing source field while preserving explicit null values.
 */
public final class DocumentCopyFieldTransformer implements DocumentFieldMappingTransformer<DocumentCopyFieldMappingRule> {

    @Override
    public Class<DocumentCopyFieldMappingRule> ruleType() {
        return DocumentCopyFieldMappingRule.class;
    }


    /**
     * builds an expression describing the operation
     */
    @Override
    public DocumentFieldMappingTransformationResult transform( DocumentCopyFieldMappingRule rule, DocumentMappingExpressionBuilder expressionBuilder ) {
        return new DocumentFieldMappingTransformationResult( expressionBuilder.copy( rule ), rule.targetPath(), List.of() );
    }


    // A zero-element list means missing;
    // a one-element list preserves null and any document/array value.
    public static PolyList<PolyValue> copy( PolyValue source, PolyList<PolyString> path, PolyList<PolyValue> defaultValue ) {
        return read( source, path, 0, defaultValue );
    }


    public static PolyList<PolyValue> copy( PolyValue source, PolyList<PolyString> path, List<PolyValue> defaultValue ) {
        return copy( source, path, PolyList.copyOf( defaultValue ) );
    }


    public static PolyList<PolyValue> copy( PolyValue source, PolyList<PolyString> path, PolyList<PolyValue> defaultValue, PolyBoolean skipMissingArrays ) {
        var value = copy( source, path, defaultValue );
        int depth = (int) path.stream().filter( segment -> segment.value.equals( "*" ) ).count();
        return skipMissingArrays.value && value.size() == 1 && onlyMissing( value.get( 0 ), depth ) ? PolyList.of() : value;
    }


    private static boolean onlyMissing( PolyValue value, int depth ) {
        if ( ScalarConversions.isNull( value ) ) {
            return false;
        }
        if ( depth == 0 ) {
            return value.isDocument() && value.asDocument().isUnset;
        }
        return value.isList() && !value.asList().isEmpty()
                && value.asList().stream().allMatch( element -> onlyMissing( (PolyValue) element, depth - 1 ) );
    }


    private static PolyList<PolyValue> read( PolyValue source, List<PolyString> path, int offset, PolyList<PolyValue> defaultValue ) {
        // For array paths, defaults fill fields inside elements, never a missing array or its parent.
        var missingValue = path.subList( offset, path.size() ).stream().anyMatch( key -> key.value.equals( "*" ) )
                ? PolyList.of() : defaultValue;
        PolyValue current = source;
        for ( int i = offset; i < path.size(); i++ ) {
            PolyString key = path.get( i );
            if ( key.value.equals( "*" ) ) {
                return readArrayElements( current, path, i + 1, defaultValue, missingValue );
            }
            if ( ScalarConversions.isNull( current ) ) {
                return missingValue;
            }
            if ( !current.isDocument() ) {
                // Arrays require an explicit traversal step.
                return current.isList() ? PolyList.of() : missingValue;
            }
            if ( !current.asDocument().containsKey( key ) ) {
                return missingValue;
            }
            current = current.asDocument().get( key );
        }
        return PolyList.of( current );
    }


    private static PolyList<PolyValue> readArrayElements( PolyValue current, List<PolyString> path, int nextOffset,
            PolyList<PolyValue> defaultValue, PolyList<PolyValue> missingValue ) {
        if ( ScalarConversions.isNull( current ) ) {
            return PolyList.of( current );
        }
        if ( !current.isList() ) {
            return missingValue;
        }
        List<PolyValue> elements = new ArrayList<>();
        for ( PolyValue element : current.asList() ) {
            var value = read( element, path, nextOffset, defaultValue );
            elements.add( value.isEmpty() ? PolyDocument.ofUnset() : value.get( 0 ) );
        }
        return PolyList.ofElements( PolyList.copyOf( elements ) );
    }

}

