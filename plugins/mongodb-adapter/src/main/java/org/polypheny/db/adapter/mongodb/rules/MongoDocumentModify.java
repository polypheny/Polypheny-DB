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

package org.polypheny.db.adapter.mongodb.rules;

import java.util.List;
import java.util.Map;
import lombok.NonNull;
import org.apache.commons.lang3.NotImplementedException;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.polypheny.db.adapter.mongodb.MongoAlg;
import org.polypheny.db.adapter.mongodb.MongoEntity;
import org.polypheny.db.adapter.mongodb.bson.BsonDynamic;
import org.polypheny.db.adapter.mongodb.bson.MongoDocumentSerializer;
import org.polypheny.db.adapter.mongodb.rules.MongoRules.MongoDocuments;
import org.polypheny.db.adapter.mongodb.util.RexToMongoTranslator;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.core.document.DocumentModify;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexDynamicParam;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;

public class MongoDocumentModify extends DocumentModify<MongoEntity> implements MongoAlg {


    protected MongoDocumentModify(
            AlgTraitSet traits,
            MongoEntity collection,
            AlgNode input,
            @NonNull Operation operation,
            Map<String, ? extends RexNode> updates,
            List<String> removes,
            Map<String, String> renames ) {
        super( traits, collection, input, operation, updates, removes, renames );
    }


    @Override
    public void implement( Implementor implementor ) {
        implementor.setDML( true );

        implementor.setEntity( entity );
        implementor.setOperation( this.getOperation() );

        switch ( this.getOperation() ) {
            case INSERT:
                handleInsert( implementor, ((MongoDocuments) input) );
                break;
            case UPDATE:
                handleUpdate( implementor );
                break;
            case MERGE:
                break;
            case DELETE:
                handleDelete( implementor );
                break;
        }
    }


    private void handleDelete( Implementor implementor ) {
        Implementor condImplementor = new Implementor( true );
        input.unwrapOrThrow( MongoAlg.class ).implement( condImplementor );

        // carry over the onlyOne flag
        if ( condImplementor.onlyOne ) {
            implementor.onlyOne = true;
        }

        implementor.filter = condImplementor.filter;

        if ( updates.isEmpty() ) {
            implementor.add( null, "{}" );
        } else {
            throw new NotImplementedException();
        }
    }


    private void handleUpdate( Implementor implementor ) {
        Implementor condImplementor = new Implementor( true );
        input.unwrapOrThrow( MongoAlg.class ).implement( condImplementor );

        implementor.filter = condImplementor.filter;
        implementor.onlyOne = condImplementor.onlyOne;

        if ( updates.values().stream().allMatch( value -> isLiteralUpdate( value )
                || isAddToSet( value ) && isLiteralUpdate( ((RexCall) value).operands.get( 1 ) ) ) ) {
            BsonDocument update = new BsonDocument();
            BsonDocument set = new BsonDocument();
            BsonDocument addToSet = new BsonDocument();
            updates.forEach( ( name, value ) -> {
                if ( isAddToSet( value ) ) {
                    BsonValue item = updateLiteral( ((RexCall) value).operands.get( 1 ) );
                    addToSet.put( name, new BsonDocument( "$each", new BsonArray( List.of( item ) ) ) );
                } else {
                    set.put( name, updateLiteral( value ) );
                }
            } );
            if ( !set.isEmpty() ) {
                update.put( "$set", set );
            }
            if ( !addToSet.isEmpty() ) {
                update.put( "$addToSet", addToSet );
            }
            if ( !renames.isEmpty() ) {
                BsonDocument fields = new BsonDocument();
                renames.forEach( ( source, target ) -> fields.put( source, new BsonString( target ) ) );
                update.put( "$rename", fields );
            }
            if ( !removes.isEmpty() ) {
                BsonDocument fields = new BsonDocument();
                removes.forEach( name -> fields.put( name, new BsonString( "" ) ) );
                update.put( "$unset", fields );
            }
            if ( !update.isEmpty() ) {
                implementor.operations.add( update );
            }
            implementor.isDocumentUpdate = true;
            return;
        }

        RexToMongoTranslator translator = new RexToMongoTranslator( List.of(), implementor, DataModel.DOCUMENT );
        BsonDocument fields = new BsonDocument();
        updates.forEach( ( name, value ) -> fields.put( name, translateUpdateExpression( value, translator ) ) );
        implementor.operations.add( new BsonDocument( "$set", fields ) );

        // MongoDB update pipelines do not accept $rename. Keep the target if the source is missing.
        renames.forEach( ( source, target ) -> {
            if ( !source.equals( target ) ) {
                BsonString sourcePath = new BsonString( "$" + source );
                BsonString targetPath = new BsonString( "$" + target );
                BsonDocument missing = new BsonDocument( "$eq", new BsonArray( List.of( new BsonDocument( "$type", sourcePath ), new BsonString( "missing" ) ) ) );
                BsonDocument value = new BsonDocument( "$cond", new BsonArray( List.of( missing, targetPath, sourcePath ) ) );
                implementor.operations.add( new BsonDocument( "$set", new BsonDocument( target, value ) ) );
                implementor.operations.add( new BsonDocument( "$unset", new BsonString( source ) ) );
            }
        } );
        if ( !removes.isEmpty() ) {
            implementor.operations.add( new BsonDocument( "$unset", new BsonArray( removes.stream().map( BsonString::new ).toList() ) ) );
        }
    }


    private static boolean isLiteralUpdate( RexNode value ) {
        return value instanceof RexLiteral || value instanceof RexDynamicParam;
    }


    private static boolean isAddToSet( RexNode value ) {
        return value instanceof RexCall call && call.getOperator().getOperatorName() == OperatorName.MQL_UPDATE_ADD_TO_SET;
    }


    private static BsonValue updateLiteral( RexNode value ) {
        return value instanceof RexDynamicParam parameter
                ? new BsonDynamic( parameter )
                : MongoDocumentSerializer.serializeValue( ((RexLiteral) value).getValue() );
    }


    private static BsonValue translateUpdateExpression( RexNode value, RexToMongoTranslator translator ) {
        if ( value instanceof RexCall call && call.operands.size() == 2 && (call.getKind() == Kind.PLUS || call.getKind() == Kind.TIMES)
                && call.operands.get( 1 ) instanceof RexCall cast && cast.getKind() == Kind.CAST
                && cast.getType().getPolyType() == PolyType.DECIMAL ) {
            String operator = call.getKind() == Kind.PLUS ? "$add" : "$multiply";
            BsonValue left = translator.translate( call.operands.get( 0 ) );
            BsonValue right = translator.translate( cast.operands.get( 0 ) );
            BsonString result = new BsonString( "$$numericResult" );
            BsonDocument nativeResult = new BsonDocument( operator, new BsonArray( List.of( left, right ) ) );
            BsonDocument exactResult = new BsonDocument( operator, new BsonArray( List.of( left, new BsonDocument( "$toDecimal", right ) ) ) );
            // MongoDB promotes integer overflow to double. Recompute only those results as decimal.
            BsonArray integerTypes = new BsonArray( List.of( new BsonString( "int" ), new BsonString( "long" ) ) );
            BsonDocument overflow = new BsonDocument( "$and", new BsonArray( List.of(
                    new BsonDocument( "$eq", new BsonArray( List.of( new BsonDocument( "$type", result ), new BsonString( "double" ) ) ) ),
                    new BsonDocument( "$in", new BsonArray( List.of( new BsonDocument( "$type", left ), integerTypes ) ) ),
                    new BsonDocument( "$in", new BsonArray( List.of( new BsonDocument( "$type", right ), integerTypes ) ) ) ) ) );
            return new BsonDocument( "$let", new BsonDocument( "vars", new BsonDocument( "numericResult", nativeResult ) )
                    .append( "in", new BsonDocument( "$cond", new BsonArray( List.of( overflow, exactResult, result ) ) ) ) );
        }
        if ( isAddToSet( value ) ) {
            RexCall call = (RexCall) value;
            BsonValue array = translator.translate( call.operands.get( 0 ) );
            BsonValue item = translator.translate( call.operands.get( 1 ) );
            BsonDocument missing = new BsonDocument( "$eq", new BsonArray( List.of( new BsonDocument( "$type", array ), new BsonString( "missing" ) ) ) );
            BsonDocument base = new BsonDocument( "$cond", new BsonArray( List.of( missing, new BsonArray(), array ) ) );
            BsonString items = new BsonString( "$$items" );
            BsonDocument contains = new BsonDocument( "$in", new BsonArray( List.of( item, items ) ) );
            BsonDocument appended = new BsonDocument( "$concatArrays", new BsonArray( List.of( items, new BsonArray( List.of( item ) ) ) ) );
            return new BsonDocument( "$let", new BsonDocument( "vars", new BsonDocument( "items", base ) )
                    .append( "in", new BsonDocument( "$cond", new BsonArray( List.of( contains, items, appended ) ) ) ) );
        }
        return translator.translate( value );
    }


    @Override
    public AlgNode copy( AlgTraitSet traitSet, List<AlgNode> inputs ) {
        return new MongoDocumentModify(
                traitSet,
                entity,
                inputs.get( 0 ),
                operation,
                updates,
                removes,
                renames );
    }


    private void handleInsert( Implementor implementor, MongoDocuments documents ) {
        if ( documents.isPrepared() ) {
            implementor.operations = documents.dynamicDocuments
                    .stream()
                    .map( rexNode -> (BsonDocument) new BsonDynamic( rexNode ) )
                    .toList();
            return;
        }
        implementor.operations = documents.documents
                .stream()
                .filter( PolyValue::isDocument )
                .map( MongoDocumentSerializer::serialize )
                .toList();
    }

}
