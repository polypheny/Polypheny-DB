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
        implementor.operations.add( setStage( fields ) );

        // Apply modifier path semantics rather than aggregation's array traversal and scalar replacement.
        renames.forEach( ( source, target ) -> {
            if ( !source.equals( target ) ) {
                implementor.operations.add( renameStage( source, target ) );
            }
        } );
        for ( String path : removes ) {
            implementor.operations.add( new BsonDocument( "$replaceWith", removeAtPath( "$$ROOT", path.split( "\\.", -1 ), 0 ) ) );
        }
    }


    private static BsonDocument setStage( BsonDocument fields ) {
        if ( fields.keySet().stream().noneMatch( path -> path.contains( "." ) ) ) {
            return new BsonDocument( "$set", fields );
        }
        // Evaluate each update expression against the input before applying modifier paths.
        BsonDocument values = new BsonDocument();
        BsonValue document = new BsonString( "$$ROOT" );
        int index = 0;
        for ( var field : fields.entrySet() ) {
            String name = "updateValue" + index;
            String parent = "updateDocument" + index;
            values.put( name, field.getValue() );
            String[] path = field.getKey().split( "\\.", -1 );
            document = let( parent, document, setAtPath( "$$" + parent, path, 0, new BsonString( "$$" + name ) ) );
            index++;
        }
        return new BsonDocument( "$replaceWith", new BsonDocument( "$let", new BsonDocument( "vars", values ).append( "in", document ) ) );
    }


    private static BsonDocument renameStage( String source, String target ) {
        String[] sourcePath = source.split( "\\.", -1 );
        String[] targetPath = target.split( "\\.", -1 );
        BsonString root = new BsonString( "$$ROOT" );
        BsonString sourceValue = new BsonString( "$$sourceValue" );
        BsonValue read = readAtPath( root, sourcePath, 0 );
        BsonValue remove = removeAtPath( root.getValue(), sourcePath, 0 );
        BsonValue write = setAtPath( "$$withoutSource", targetPath, 0, sourceValue );
        BsonValue rename = let( "withoutSource", remove, write );
        return new BsonDocument( "$replaceWith", let( "sourceValue", read,
                arguments( "$cond", hasType( sourceValue, "missing" ), root, rename ) ) );
    }


    private static BsonValue readAtPath( BsonString parent, String[] path, int offset ) {
        BsonString field = new BsonString( parent.getValue() + "." + path[offset] );
        if ( offset == path.length - 1 ) {
            return field;
        }
        return arguments( "$cond", hasType( field, "object" ), readAtPath( field, path, offset + 1 ), new BsonString( "$$REMOVE" ) );
    }


    private static BsonDocument removeAtPath( String parent, String[] path, int offset ) {
        String name = path[offset];
        BsonString document = new BsonString( parent );
        if ( offset == path.length - 1 ) {
            BsonDocument fields = new BsonDocument( "$objectToArray", document );
            BsonDocument otherFields = new BsonDocument( "$filter", new BsonDocument( "input", fields )
                    .append( "as", new BsonString( "property" ) )
                    .append( "cond", arguments( "$ne", new BsonString( "$$property.k" ), new BsonDocument( "$literal", new BsonString( name ) ) ) ) );
            return new BsonDocument( "$arrayToObject", otherFields );
        }
        String child = parent + "." + name;
        BsonValue updatedChild = removeAtPath( child, path, offset + 1 );
        return arguments( "$cond", hasType( new BsonString( child ), "object" ), mergeField( document, name, updatedChild ), document );
    }


    private static BsonDocument setAtPath( String parent, String[] path, int offset, BsonValue value ) {
        String name = path[offset];
        BsonString document = new BsonString( parent );
        if ( offset == path.length - 1 ) {
            return mergeField( document, name, value );
        }
        BsonString previous = new BsonString( parent + "." + name );
        String variable = "destinationParent" + offset;
        BsonString child = new BsonString( "$$" + variable );
        BsonValue destination = arguments( "$cond", hasType( previous, "missing" ), new BsonDocument(), previous );
        BsonValue updatedChild = setAtPath( child.getValue(), path, offset + 1, value );
        // Force MongoDB to reject the update on a non-document destination instead of replacing it.
        BsonDocument invalidDestination = new BsonDocument( "$toInt", new BsonDocument( "$type", child ) );
        return let( variable, destination,
                arguments( "$cond", hasType( child, "object" ), mergeField( document, name, updatedChild ), invalidDestination ) );
    }


    private static BsonDocument mergeField( BsonString document, String field, BsonValue value ) {
        return arguments( "$mergeObjects", document, new BsonDocument( field, value ) );
    }


    private static BsonDocument hasType( BsonValue value, String type ) {
        return arguments( "$eq", new BsonDocument( "$type", value ), new BsonString( type ) );
    }


    private static BsonDocument let( String name, BsonValue value, BsonValue expression ) {
        return new BsonDocument( "$let", new BsonDocument( "vars", new BsonDocument( name, value ) ).append( "in", expression ) );
    }


    private static BsonDocument arguments( String operator, BsonValue... values ) {
        return new BsonDocument( operator, new BsonArray( List.of( values ) ) );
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
