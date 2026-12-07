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
import java.util.Map;
import java.util.Optional;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConvertFieldMappingRule;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.document.PolyDocument;


/** Projects a conversion with the source type resolved for each document. */
public final class DocumentConvertFieldTransformer implements DocumentFieldMappingTransformer<DocumentConvertFieldMappingRule> {

    @Override
    public Class<DocumentConvertFieldMappingRule> ruleType() {
        return DocumentConvertFieldMappingRule.class;
    }


    @Override
    public DocumentFieldMappingTransformationResult transform( DocumentConvertFieldMappingRule rule, DocumentMappingExpressionBuilder expressionBuilder ) {
        return new DocumentFieldMappingTransformationResult( expressionBuilder.convert( rule ), rule.targetPath(), List.of( rule.sourcePath() ) );
    }


    public static PolyList<PolyValue> convert( PolyList<PolyValue> input, PolyList<PolyString> path, PolyString targetType,
            PolyNumber precision, PolyNumber scale, PolyString mappingName, PolyList<PolyValue> defaultValue, PolyBoolean errorAsDefault, DataContext context ) {
        if ( input.isEmpty() || ScalarConversions.isNull( input.get( 0 ) ) || input.get( 0 ).isDocument() && input.get( 0 ).asDocument().isUnset ) {
            return input;
        }
        PolyValue value = input.get( 0 );
        var arrayResult = traverseArray( value, path, targetType, precision, scale, mappingName, defaultValue, errorAsDefault, context );
        if ( arrayResult.isPresent() ) {
            return arrayResult.get();
        }
        try {
            return PolyList.of( ScalarConversions.convert( value, value.type, PolyType.valueOf( targetType.value ), precision.intValue(), scale.intValue(), context ) );
        } catch ( RuntimeException e ) {
            // return default value on error
            if ( !defaultValue.isEmpty() ) {
                return defaultValue;
            }
            List<String> segments = path.stream().map( segment -> segment.value ).toList();
            var error = MappingError.Execution.conversionFailed( mappingName.value, "document", String.join( ".", segments ).replace( ".[", "[" ), value,
                    value.type.name(), targetType.value, e );
            if ( errorAsDefault.value ) {
                // Keep conversion errors distinct from configured scalar defaults in normal query results.
                return PolyList.of( PolyDocument.ofDocument( Map.of( PolyString.of( "$conversionError" ), PolyString.of( error.getMessage() ) ) ) );
            }
            throw error;
        }
    }


    private static Optional<PolyList<PolyValue>> traverseArray( PolyValue value, PolyList<PolyString> path, PolyString targetType,
            PolyNumber precision, PolyNumber scale, PolyString mappingName, PolyList<PolyValue> defaultValue, PolyBoolean errorAsDefault, DataContext context ) {
        // stores the position of the next "*" array step in the source path
        int traversal = -1;
        for ( int i = 0; i < path.size(); i++ ) {
            if ( path.get( i ).value.equals( "*" ) ) {
                traversal = i;
                break;
            }
        }
        if ( traversal >= 0 && value.isList() ) {
            return Optional.of( convertArrayElements( value.asList(), path, traversal, targetType, precision, scale, mappingName, defaultValue, errorAsDefault, context ) );
        }
        return Optional.empty();
    }


    private static PolyList<PolyValue> convertArrayElements( PolyList<PolyValue> values, PolyList<PolyString> path, int traversal, PolyString targetType,
            PolyNumber precision, PolyNumber scale, PolyString mappingName, PolyList<PolyValue> defaultValue, PolyBoolean errorAsDefault, DataContext context ) {
        List<PolyValue> elements = new ArrayList<>();
        for ( int i = 0; i < values.size(); i++ ) {
            var elementPath = new ArrayList<>( path );
            elementPath.set( traversal, PolyString.of( "[" + i + "]" ) );
            elements.add( convert( PolyList.of( values.get( i ) ), PolyList.copyOf( elementPath ), targetType,
                    precision, scale, mappingName, defaultValue, errorAsDefault, context ).get( 0 ) );
        }
        return PolyList.ofElements( PolyList.copyOf( elements ) );
    }

}

