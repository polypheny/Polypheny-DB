/*
 * Copyright 2019-2025 The Polypheny Project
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

package org.polypheny.db.algebra.polyalg.parser.nodes;

import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;
import lombok.NonNull;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.algebra.type.AlgDataTypeFieldImpl;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.Pair;

public class PolyAlgDataType extends PolyAlgNode {

    private final String type;
    private final List<Integer> args; // precision / scale
    private final List<Pair<String, PolyAlgDataType>> pathFields;
    private final boolean nullable, isArray;


    public PolyAlgDataType( @NonNull String type, @NonNull List<Integer> args, boolean nullable, boolean isArray, ParserPos pos ) {
        this( type, args, null, nullable, isArray, pos );
    }


    public PolyAlgDataType( String type, List<Integer> args, List<Pair<String, PolyAlgDataType>> pathFields,
            boolean nullable, boolean isArray, ParserPos pos ) {
        super( pos );
        this.type = type;
        this.args = args;
        this.pathFields = pathFields;
        this.nullable = nullable;
        this.isArray = isArray;
    }


    public AlgDataType toAlgDataType() {
        AlgDataTypeFactory factory = AlgDataTypeFactory.DEFAULT;
        PolyType polyType = getPolyType();
        AlgDataType dataType;
        if ( pathFields != null ) {
            if ( polyType != PolyType.PATH ) {
                throw new GenericRuntimeException( "Named bindings require a PATH type." );
            }
            List<AlgDataTypeField> fields = new ArrayList<>();
            for ( var field : pathFields ) {
                fields.add( new AlgDataTypeFieldImpl( -1L, field.left, fields.size(), field.right.toAlgDataType() ) );
            }
            dataType = factory.createPathType( fields );
        } else {
            dataType = switch ( args.size() ) {
                case 0 -> factory.createPolyType( polyType );
                case 1 -> factory.createPolyType( polyType, args.get( 0 ) );
                case 2 -> factory.createPolyType( polyType, args.get( 0 ), args.get( 1 ) );
                default -> throw new GenericRuntimeException( "Unexpected number of type arguments: " + args.size() );
            };
        }
        if ( isArray ) {
            dataType = factory.createArrayType( dataType, -1 );
        }
        return factory.createTypeWithNullability( dataType, nullable );
    }


    public PolyType getPolyType() {
        return "Path".equalsIgnoreCase( type ) ? PolyType.PATH : PolyType.get( type );
    }


    @Override
    public String toString() {
        String str = type;
        if ( !args.isEmpty() ) {
            str += "(";
            StringJoiner joiner = new StringJoiner( ", " );
            for ( Integer arg : args ) {
                joiner.add( arg.toString() );
            }
            str += joiner + ")";
        }
        return str;
    }

}
