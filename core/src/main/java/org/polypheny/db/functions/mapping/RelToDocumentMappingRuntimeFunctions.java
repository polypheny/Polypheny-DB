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

package org.polypheny.db.functions.mapping;

import java.util.Map;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.DocumentConversions;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.category.PolyNumber;

public final class RelToDocumentMappingRuntimeFunctions {

    private RelToDocumentMappingRuntimeFunctions() {
    }


    public static PolyValue convertColumn( PolyValue value, PolyType sourceType, PolyType targetType,
            PolyNumber precision, PolyNumber scale, PolyString mapping, PolyString column, PolyString targetPath,
            PolyList<PolyValue> fallback, PolyBoolean errorAsDefault, DataContext context ) {
        if ( ScalarConversions.isNull( value ) ) {
            return PolyNull.NULL;
        }
        try {
            return targetType == PolyType.DOCUMENT ? DocumentConversions.convert( value, sourceType )
                    : ScalarConversions.convert( value, sourceType, targetType, precision.intValue(), scale.intValue(), context );
        } catch ( RuntimeException cause ) {
            if ( !fallback.isEmpty() ) {
                return fallback.get( 0 );
            }
            var error = MappingError.Execution.conversionFailed( mapping.value, "document", column.value + " -> " + targetPath.value,
                    value, sourceType.name(), targetType.name(), cause );
            if ( errorAsDefault.value ) {
                return PolyDocument.ofDocument( Map.of( PolyString.of( "$conversionError" ), PolyString.of( error.getMessage() ) ) );
            }
            throw error;
        }
    }


    public static PolyValue copyColumn( PolyValue value, PolyValue fallback ) {
        return ScalarConversions.isNull( value ) ? fallback : value;
    }

}

