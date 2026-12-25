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

package org.polypheny.db.algebra.mapping.operator;

import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.util.Litmus;


/**
 * Defines document field conversion while preserving field presence.
 * Operands are the field value, source path, target type, precision, scale, mapping name, optional conversion-failure default, and whether to return the conversion error.
 */
public final class DocumentMappingConvertOperator extends LangFunctionOperator {

    public static final DocumentMappingConvertOperator INSTANCE = new DocumentMappingConvertOperator();
    private static final int OPERAND_COUNT = 8;


    public DocumentMappingConvertOperator() {
        super( "$documentMappingConvert", Kind.DOCUMENT_MAPPING_CONVERT,
                binding -> binding.getOperandType( 0 ), operands -> operands.get( 0 ) );
    }


    @Override
    public boolean validRexOperands( int count, Litmus litmus ) {
        return litmus.check( count == OPERAND_COUNT,
                "$documentMappingConvert requires a field value, source path, target type, precision, scale, mapping name, default value and error-as-default setting" );
    }

}
