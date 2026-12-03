/*
 * Copyright 2019-2024 The Polypheny Project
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

package org.polypheny.db.languages.mql;

import lombok.Getter;
import org.bson.BsonDocument;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.languages.mql.Mql.Type;


@Getter
public class MqlFindOneAndDelete extends MqlDelete implements MqlQueryStatement {

    private final BsonDocument sort;
    private final BsonDocument collation;


    public MqlFindOneAndDelete( ParserPos pos, String collection, String namespace, BsonDocument query, BsonDocument options ) {
        super( pos, collection, namespace, query, options, true );
        this.sort = documentOption( options, "sort" );
        this.collation = documentOption( options, "collation" );
    }


    private static BsonDocument documentOption( BsonDocument options, String name ) {
        if ( options == null || !options.containsKey( name ) ) {
            return null;
        }
        if ( !options.isDocument( name ) ) {
            throw new GenericRuntimeException( "findOneAndDelete " + name + " must be a document." );
        }
        return options.getDocument( name );
    }


    @Override
    public Type getMqlKind() {
        return Type.FIND_DELETE;
    }

}
