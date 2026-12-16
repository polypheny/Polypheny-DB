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

import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.catalog.entity.mapping.rules.RelConstantColumnMappingRule;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.ScalarConversions;


/**
 * Projects a typed constant for each row of the physical source.
 */
public final class RelConstantColumnTransformer implements RelColumnMappingTransformer<RelConstantColumnMappingRule> {

    @Override
    public Class<RelConstantColumnMappingRule> ruleType() {
        return RelConstantColumnMappingRule.class;
    }


    @Override
    public RexNode transform( RelConstantColumnMappingRule rule, AlgDataTypeField targetField, RelMappingExpressionBuilder expressionBuilder ) {
        var rex = expressionBuilder.getRexBuilder();
        return ScalarConversions.isNull( rule.value() ) ? rex.makeNullLiteral( targetField.getType() )
                : rex.makeLiteral( rule.value(), targetField.getType() );
    }

}
