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

package org.polypheny.db.algebra.polyalg.arguments;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import lombok.Getter;
import lombok.NonNull;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.polyalg.PolyAlgDeclaration.ParamType;
import org.polypheny.db.algebra.polyalg.PolyAlgUtils;
import org.polypheny.db.type.entity.PolyString;

@Getter
public class StringArg implements PolyAlgArg {

    public static final StringArg NULL = new StringArg( null );

    private final String arg;
    private final String alias;
    private final boolean quoted;


    public StringArg( String arg ) {
        this( arg, null );
    }


    public StringArg( String arg, String alias ) {
        this( arg, alias, false );
    }


    private StringArg( String arg, String alias, boolean quoted ) {
        this.arg = arg;
        this.alias = alias;
        this.quoted = quoted;
    }


    public static StringArg quoted( String arg ) {
        return new StringArg( arg, null, true );
    }


    @Override
    public ParamType getType() {
        return ParamType.STRING;
    }


    @Override
    public String toPolyAlg( AlgNode context, @NonNull List<String> inputFieldNames ) {
        if ( arg == null ) {
            return "";
        }
        return PolyAlgUtils.appendAlias( quoted ? PolyString.of( arg ).toQuotedJson() : arg, alias );
    }


    @Override
    public ObjectNode serialize( AlgNode context, @NonNull List<String> inputFieldNames, ObjectMapper mapper ) {
        ObjectNode node = mapper.createObjectNode();
        node.put( "arg", arg );
        if ( alias != null ) {
            node.put( "alias", alias );
        }
        return node;
    }

}
