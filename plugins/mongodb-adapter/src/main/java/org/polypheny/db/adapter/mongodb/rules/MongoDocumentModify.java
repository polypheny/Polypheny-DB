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
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonNull;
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
import org.polypheny.db.rex.RexFieldAccess;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNameRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.schema.document.DocumentUtil;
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

        if ( updates.containsKey( DocumentUtil.REPLACE_WHOLE_DOCUMENT ) ) {
            RexToMongoTranslator translator = new RexToMongoTranslator( List.of(), implementor, DataModel.DOCUMENT );
            implementor.operations.add( new BsonDocument( "$replaceWith", translator.translate( updates.get( DocumentUtil.REPLACE_WHOLE_DOCUMENT ) ) ) );
            return;
        }
        if ( updates.values().stream().allMatch( value -> isLiteralUpdate( value )
                || isAddToSet( value ) && isLiteralUpdate( ((RexCall) value).operands.get( 1 ) ) ) ) {
            BsonDocument update = new BsonDocument();
            BsonDocument set = new BsonDocument();
            BsonDocument addToSet = new BsonDocument();
            updates.forEach( ( name, value ) -> {
                if ( isAddToSet( value ) ) {
                    BsonValue items = updateLiteral( ((RexCall) value).operands.get( 1 ) );
                    addToSet.put( name, new BsonDocument( "$each", items ) );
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
            implementor.operations.add( new BsonDocument( "$replaceWith", removeAtPath( "$$ROOT", path.split( "\\.", -1 ), 0, true ) ) );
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
            document = let( parent, document, setAtPath( "$$" + parent, path, 0, new BsonString( "$$" + name ), true ) );
            index++;
        }
        return new BsonDocument( "$replaceWith", new BsonDocument( "$let", new BsonDocument( "vars", values ).append( "in", document ) ) );
    }


    private static BsonDocument renameStage( String source, String target ) {
        String[] sourcePath = source.split( "\\.", -1 );
        String[] targetPath = target.split( "\\.", -1 );
        BsonString root = new BsonString( "$$ROOT" );
        BsonString sourceValue = new BsonString( "$$sourceValue" );
        BsonValue read = readAtPath( root, sourcePath, 0, false );
        BsonValue remove = removeAtPath( root.getValue(), sourcePath, 0, false );
        BsonValue write = setAtPath( "$$withoutSource", targetPath, 0, sourceValue, false );
        BsonValue rename = let( "withoutSource", remove, write );
        return new BsonDocument( "$replaceWith", let( "sourceValue", read,
                arguments( "$cond", hasType( sourceValue, "missing" ), root, rename ) ) );
    }


    private static BsonValue readAtPath( BsonString parent, String[] path, int offset, boolean allowArrays ) {
        String name = path[offset];
        BsonValue missing = new BsonString( "$$REMOVE" );
        BsonValue field = new BsonString( parent.getValue() + "." + name );
        int position = allowArrays ? DocumentUtil.updateArrayPosition( name ) : -1;
        BsonValue other = position < 0
                ? (allowArrays ? missing : arguments( "$cond", hasType( parent, "array" ), invalidType( parent ), missing ))
                : arguments( "$cond", hasType( parent, "array" ), arguments( "$arrayElemAt", parent, new BsonInt32( position ) ), missing );
        BsonValue value = arguments( "$cond", hasType( parent, "object" ), field, other );
        if ( offset == path.length - 1 ) {
            return value;
        }
        String child = "readChild" + offset;
        return let( child, value, readAtPath( new BsonString( "$$" + child ), path, offset + 1, allowArrays ) );
    }


    private static BsonDocument removeAtPath( String parent, String[] path, int offset, boolean allowArrays ) {
        String name = path[offset];
        BsonString document = new BsonString( parent );
        BsonValue objectResult;
        boolean last = offset == path.length - 1;
        if ( last ) {
            BsonDocument fields = new BsonDocument( "$objectToArray", document );
            BsonDocument otherFields = new BsonDocument( "$filter", new BsonDocument( "input", fields )
                    .append( "as", new BsonString( "property" ) )
                    .append( "cond", arguments( "$ne", new BsonString( "$$property.k" ), new BsonDocument( "$literal", new BsonString( name ) ) ) ) );
            objectResult = new BsonDocument( "$arrayToObject", otherFields );
        } else {
            String child = parent + "." + name;
            objectResult = mergeField( document, name, removeAtPath( child, path, offset + 1, allowArrays ) );
        }
        BsonValue other = document;
        int position = allowArrays ? DocumentUtil.updateArrayPosition( name ) : -1;
        if ( position >= 0 ) {
            BsonInt32 index = new BsonInt32( position );
            BsonValue arrayResult = last
                    ? replaceArrayElement( document, index, BsonNull.VALUE, false )
                    : let( "removeChild" + offset, arguments( "$arrayElemAt", document, index ),
                            replaceArrayElement( document, index, removeAtPath( "$$removeChild" + offset, path, offset + 1, true ), false ) );
            other = arguments( "$cond", hasType( document, "array" ), arrayResult, document );
        }
        return arguments( "$cond", hasType( document, "object" ), objectResult, other );
    }


    private static BsonDocument setAtPath( String parent, String[] path, int offset, BsonValue value, boolean allowArrays ) {
        String name = path[offset];
        BsonString container = new BsonString( parent );
        if ( allowArrays && name.equals( "$[]" ) ) {
            String element = "positionalElement" + offset;
            BsonValue replacement = offset == path.length - 1 ? value : setAtPath( "$$" + element, path, offset + 1, value, true );
            BsonDocument mapped = new BsonDocument( "$map", new BsonDocument( "input", container )
                    .append( "as", new BsonString( element ) ).append( "in", replacement ) );
            return arguments( "$cond", hasType( container, "array" ), mapped, invalidType( container ) );
        }
        int position = allowArrays ? DocumentUtil.updateArrayPosition( name ) : -1;
        BsonInt32 index = new BsonInt32( position );
        BsonValue isArray = position < 0 ? BsonBoolean.FALSE : hasType( container, "array" );
        String updatedValue = "updatedChild" + offset;
        BsonString updated = new BsonString( "$$" + updatedValue );
        BsonValue result = mergeField( container, name, updated );
        if ( position >= 0 ) {
            result = arguments( "$cond", isArray, replaceArrayElement( container, index, updated, true ), result );
        }
        BsonValue replacement = value;
        if ( offset < path.length - 1 ) {
            String previousName = "previousChild" + offset;
            BsonString previous = new BsonString( "$$" + previousName );
            String childName = "destinationParent" + offset;
            BsonValue field = new BsonString( parent + "." + name );
            if ( position >= 0 ) {
                field = arguments( "$cond", isArray, arguments( "$arrayElemAt", container, index ), field );
            }
            replacement = let( previousName, field, let( childName,
                    arguments( "$cond", hasType( previous, "missing" ), new BsonDocument(), previous ),
                    setAtPath( "$$" + childName, path, offset + 1, value, allowArrays ) ) );
        }
        // Reject a scalar parent, as a MongoDB update modifier does.
        return arguments( "$cond", arguments( "$or", hasType( container, "object" ), isArray ),
                let( updatedValue, replacement, result ), invalidType( container ) );
    }


    private static BsonValue replaceArrayElement( BsonValue array, BsonInt32 index, BsonValue value, boolean pad ) {
        BsonDocument length = new BsonDocument( "$size", array );
        BsonValue end = pad ? arguments( "$max", length, new BsonInt32( index.getValue() + 1 ) ) : length;
        BsonString position = new BsonString( "$$arrayIndex" );
        BsonValue previous = arguments( "$arrayElemAt", array, position );
        return new BsonDocument( "$map", new BsonDocument( "input", arguments( "$range", new BsonInt32( 0 ), end ) )
                .append( "as", new BsonString( "arrayIndex" ) )
                .append( "in", arguments( "$cond", arguments( "$eq", position, index ), value,
                        arguments( "$ifNull", previous, BsonNull.VALUE ) ) ) );
    }


    private static BsonDocument mergeField( BsonString document, String field, BsonValue value ) {
        return arguments( "$mergeObjects", document, new BsonDocument( field, value ) );
    }


    private static BsonDocument hasType( BsonValue value, String type ) {
        return arguments( "$eq", new BsonDocument( "$type", value ), new BsonString( type ) );
    }


    private static BsonDocument invalidType( BsonValue value ) {
        return new BsonDocument( "$toInt", new BsonDocument( "$type", value ) );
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


    private static BsonValue translateModifierOperand( RexNode operand, RexToMongoTranslator translator ) {
        String path = operand instanceof RexFieldAccess fieldAccess ? fieldAccess.getField().getName()
                : operand instanceof RexNameRef nameRef ? nameRef.getName() : null;
        if ( path == null || !path.contains( "." ) ) {
            return translator.translate( operand );
        }
        // Aggregation dotted paths traverse arrays without interpreting numeric segments as positions.
        return readAtPath( new BsonString( "$$ROOT" ), path.split( "\\.", -1 ), 0, true );
    }


    private static BsonValue translateUpdateExpression( RexNode value, RexToMongoTranslator translator ) {
        if ( !(value instanceof RexCall call) || call.operands.size() != 2 ) {
            return translator.translate( value );
        }
        OperatorName operatorName = call.getOperator().getOperatorName();
        boolean increment = operatorName == OperatorName.MQL_UPDATE_INC;
        boolean multiply = operatorName == OperatorName.MQL_UPDATE_MUL;
        if ( increment || multiply || (call.getKind() == Kind.PLUS || call.getKind() == Kind.TIMES)
                && call.operands.get( 1 ) instanceof RexCall cast && cast.getKind() == Kind.CAST
                && cast.getType().getPolyType() == PolyType.DECIMAL ) {
            String operator = increment || call.getKind() == Kind.PLUS ? "$add" : "$multiply";
            BsonValue left = translateModifierOperand( call.operands.get( 0 ), translator );
            RexNode operand = call.operands.get( 1 );
            BsonValue right = translator.translate( operand instanceof RexCall cast && cast.getKind() == Kind.CAST ? cast.operands.get( 0 ) : operand );
            BsonString result = new BsonString( "$$numericResult" );
            BsonDocument nativeResult = new BsonDocument( operator, new BsonArray( List.of( left, right ) ) );
            BsonDocument exactResult = new BsonDocument( operator, new BsonArray( List.of( left, new BsonDocument( "$toDecimal", right ) ) ) );
            // MongoDB promotes integer overflow to double. Recompute only those results as decimal.
            BsonArray integerTypes = new BsonArray( List.of( new BsonString( "int" ), new BsonString( "long" ) ) );
            BsonDocument overflow = new BsonDocument( "$and", new BsonArray( List.of(
                    new BsonDocument( "$eq", new BsonArray( List.of( new BsonDocument( "$type", result ), new BsonString( "double" ) ) ) ),
                    new BsonDocument( "$in", new BsonArray( List.of( new BsonDocument( "$type", left ), integerTypes ) ) ),
                    new BsonDocument( "$in", new BsonArray( List.of( new BsonDocument( "$type", right ), integerTypes ) ) ) ) ) );
            BsonDocument resultOrOverflow = new BsonDocument( "$let", new BsonDocument( "vars", new BsonDocument( "numericResult", nativeResult ) )
                    .append( "in", new BsonDocument( "$cond", new BsonArray( List.of( overflow, exactResult, result ) ) ) ) );
            if ( !increment && !multiply ) {
                return resultOrOverflow;
            }
            BsonDocument invalid = new BsonDocument( "$toInt", new BsonDocument( "$type", left ) );
            BsonValue initial = multiply
                    ? new BsonDocument( "$convert", new BsonDocument( "input", new BsonInt32( 0 ) ).append( "to", new BsonDocument( "$type", right ) ) )
                    : right;
            return arguments( "$cond", hasType( left, "missing" ), initial,
                    arguments( "$cond", new BsonDocument( "$isNumber", left ), resultOrOverflow, invalid ) );
        }
        if ( operatorName == OperatorName.MQL_UPDATE_MIN || operatorName == OperatorName.MQL_UPDATE_MAX ) {
            BsonValue previous = translateModifierOperand( call.operands.get( 0 ), translator );
            BsonValue candidate = translator.translate( call.operands.get( 1 ) );
            String comparison = operatorName == OperatorName.MQL_UPDATE_MIN ? "$lt" : "$gt";
            return arguments( "$cond", arguments( "$or", hasType( previous, "missing" ), arguments( comparison, candidate, previous ) ), candidate, previous );
        }
        if ( isAddToSet( value ) ) {
            BsonValue array = translateModifierOperand( call.operands.get( 0 ), translator );
            BsonValue items = translator.translate( call.operands.get( 1 ) );
            BsonDocument base = arguments( "$cond", hasType( array, "missing" ), new BsonArray(), array );
            BsonString checkedArray = new BsonString( "$$addToSetArray" );
            BsonString current = new BsonString( "$$value" );
            BsonString item = new BsonString( "$$this" );
            BsonDocument contains = arguments( "$in", item, current );
            BsonDocument appended = arguments( "$concatArrays", current, new BsonArray( List.of( item ) ) );
            BsonDocument reduce = new BsonDocument( "$reduce", new BsonDocument( "input", items ).append( "initialValue", checkedArray )
                    .append( "in", arguments( "$cond", contains, current, appended ) ) );
            return let( "addToSetArray", base, arguments( "$cond", hasType( checkedArray, "array" ), reduce, invalidType( checkedArray ) ) );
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
