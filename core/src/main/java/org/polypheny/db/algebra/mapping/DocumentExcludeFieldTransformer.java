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
import org.polypheny.db.catalog.entity.mapping.rules.DocumentExcludeFieldMappingRule;


/** Suppresses pass-through without reading or producing a field value. */
public final class DocumentExcludeFieldTransformer implements DocumentFieldMappingTransformer<DocumentExcludeFieldMappingRule> {

    // tells the registry which mapping rule class the transformer handles
    @Override
    public Class<DocumentExcludeFieldMappingRule> ruleType() {
        return DocumentExcludeFieldMappingRule.class;
    }


    @Override
    public DocumentFieldMappingTransformationResult transform( DocumentExcludeFieldMappingRule rule, DocumentMappingExpressionBuilder expressionBuilder ) {
        return new DocumentFieldMappingTransformationResult( expressionBuilder.exclude(), List.of(), List.of( rule.sourcePath() ) );
    }

}

