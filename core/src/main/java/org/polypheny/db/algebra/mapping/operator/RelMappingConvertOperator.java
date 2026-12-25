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
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.util.Litmus;


/**
 * Defines relational mapping conversion with an explicitly supplied result type.
 * Operands are the value, target column name, mapping name, target table name, and optional default wrapped in an array.
 */
public final class RelMappingConvertOperator extends LangFunctionOperator {

    public static final RelMappingConvertOperator INSTANCE = new RelMappingConvertOperator();
    private static final int OPERAND_COUNT = 5;


    public RelMappingConvertOperator() {
        super( "$relMappingConvert", Kind.REL_MAPPING_CONVERT,
                binding -> requireExplicitResultType(), operands -> requireExplicitResultType() );
    }


    private static AlgDataType requireExplicitResultType() {
        throw MappingError.Missing.conversionResultType();
    }


    @Override
    public boolean validRexOperands( int count, Litmus litmus ) {
        return litmus.check( count == OPERAND_COUNT,
                "$relMappingConvert requires a value, target column name, mapping name, target table name and default value" );
    }

}
