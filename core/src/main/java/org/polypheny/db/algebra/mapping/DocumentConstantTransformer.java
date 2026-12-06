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
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;


/**
 * Projects a constant value into a mapped document field.
 */
public final class DocumentConstantTransformer implements DocumentFieldMappingTransformer<DocumentConstantMappingRule> {

    @Override
    public Class<DocumentConstantMappingRule> ruleType() {
        return DocumentConstantMappingRule.class;
    }


    @Override
    public DocumentFieldMappingTransformationResult transform( DocumentConstantMappingRule rule, DocumentMappingExpressionBuilder expressionBuilder ) {
        // Constants replace their target in entire-document mode without consuming a source field.
        return new DocumentFieldMappingTransformationResult( expressionBuilder.getRexBuilder().makeArray( expressionBuilder.getFieldType(), List.of( rule.value() ) ),
                rule.targetPath(), List.of( rule.targetPath() ) );
    }

}
