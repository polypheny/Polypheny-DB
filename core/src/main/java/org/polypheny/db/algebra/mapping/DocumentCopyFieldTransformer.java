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

import java.util.List;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentCopyFieldMappingRule;
import org.polypheny.db.type.ScalarConversions;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;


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
        return new DocumentFieldMappingTransformationResult( expressionBuilder.copy( rule ), rule.targetPath(), List.of( rule.sourcePath() ) );
    }


    // A zero-element list means missing; a one-element list preserves null and any document/array value.
    public static PolyList<PolyValue> copy( PolyValue source, PolyList<PolyString> path, PolyList<PolyValue> defaultValue ) {
        PolyValue current = source;
        for ( PolyString key : path ) {
            if ( ScalarConversions.isNull( current ) ) {
                return defaultValue;
            }
            if ( !current.isDocument() ) {
                // Array traversal is unsupported and must not trigger a default.
                return current.isList() ? PolyList.of() : defaultValue;
            }
            if ( !current.asDocument().containsKey( key ) ) {
                return defaultValue;
            }
            current = current.asDocument().get( key );
        }
        return PolyList.of( current );
    }

}

