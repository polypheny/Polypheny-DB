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

package org.polypheny.db.algebra.enumerable;


import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.core.AlgFactories;
import org.polypheny.db.algebra.mapping.operator.DocumentMappingProjectOperator;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.plan.AlgOptRule;
import org.polypheny.db.plan.AlgOptRuleCall;
import org.polypheny.db.rex.RexCall;


/**
 * Identifies mapping calculations after the physical Calc rules have finished.
 * */
public final class EnumerableMappingRule extends AlgOptRule {

    public static final EnumerableMappingRule INSTANCE = new EnumerableMappingRule();


    private EnumerableMappingRule() {
        super( operand( EnumerableCalc.class, null, EnumerableMappingRule::isMappingCalc,
                any() ), AlgFactories.LOGICAL_BUILDER, "EnumerableMappingRule" );
    }


    private static boolean isMappingCalc( EnumerableCalc calc ) {
        return !(calc instanceof EnumerableMapping)
                && calc.getProgram().getExprList().stream().anyMatch( expression -> expression.isA( Kind.MAPPING_CONVERSION )
                || expression instanceof RexCall call && call.getOperator() instanceof DocumentMappingProjectOperator );
    }


    @Override
    public void onMatch( AlgOptRuleCall call ) {
        EnumerableCalc calc = call.alg( 0 );
        call.transformTo( calc.getModel() == DataModel.DOCUMENT
                ? new EnumerableDocumentToDocumentMapping( calc.getTraitSet(), calc.getInput(), calc.getProgram() )
                : new EnumerableRelToRelMapping( calc.getTraitSet(), calc.getInput(), calc.getProgram() ) );
    }

}
