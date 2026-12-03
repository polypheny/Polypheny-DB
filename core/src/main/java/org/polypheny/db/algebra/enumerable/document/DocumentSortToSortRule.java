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

package org.polypheny.db.algebra.enumerable.document;

import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.polypheny.db.algebra.AlgCollation;
import org.polypheny.db.algebra.AlgCollations;
import org.polypheny.db.algebra.AlgFieldCollation;
import org.polypheny.db.algebra.enumerable.document.DocumentFilterToCalcRule.NameRefReplacer;
import org.polypheny.db.algebra.logical.document.LogicalDocumentSort;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelSort;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.plan.AlgOptRule;
import org.polypheny.db.plan.AlgOptRuleCall;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNameRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.schema.document.DocumentUtil;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;

public class DocumentSortToSortRule extends AlgOptRule {

    public static final DocumentSortToSortRule INSTANCE = new DocumentSortToSortRule();


    private DocumentSortToSortRule() {
        super( operand( LogicalDocumentSort.class, any() ), DocumentSortToSortRule.class.getSimpleName() );
    }


    @Override
    public void onMatch( AlgOptRuleCall call ) {
        LogicalDocumentSort sort = call.alg( 0 );
        AlgBuilder builder = call.builder();
        builder.push( sort.getInput() );

        AlgCollation collation = sort.collation;
        if ( !sort.fieldExps.isEmpty() ) {
            // we have to project the target keys out to use it in the sort
            builder.transform( ModelTrait.RELATIONAL, DocumentType.ofRelational(), false, null );
            List<AlgFieldCollation> keys = collation.getFieldCollations();
            List<RexNode> sortKeys;
            if ( keys.size() > 1 && keys.stream().map( key -> sort.fieldExps.get( key.getFieldIndex() ) )
                    .allMatch( expr -> expr instanceof RexNameRef ref && !ref.names.isEmpty() ) ) {
                sortKeys = List.of( compoundSortKey( sort, keys ) );
                collation = AlgCollations.of( new AlgFieldCollation( 0 ) );
            } else {
                NameRefReplacer visitor = new NameRefReplacer( sort.getCluster(), false, builder.peek() );
                sortKeys = IntStream.range( 0, sort.fieldExps.size() ).mapToObj( index -> sortKey( index, sort, visitor ) ).toList();
            }
            List<RexNode> inputs = Stream.concat(
                    Stream.of(
                            RexIndexRef.of( 0, DocumentType.ofId().asRelational().getFields() ),
                            RexIndexRef.of( 1, DocumentType.ofId().asRelational().getFields() ) ),
                    sortKeys.stream() ).toList();
            builder.push( LogicalRelProject.create( builder.build(), inputs, IntStream.range( 0, inputs.size() ).mapToObj( i -> "in" + i ).toList() ) );
            collation = AlgCollations.shift( collation, DocumentType.ofRelational().getFieldCount() );
        }
        builder.push( LogicalRelSort.create( builder.build(), collation, sort.offset, sort.fetch ) );

        if ( !sort.fieldExps.isEmpty() ) {
            // we have to restore the initial structure
            builder.push( LogicalRelProject.create( builder.build(),
                    List.of( RexIndexRef.of( 0, DocumentType.ofRelational().getFields() ), RexIndexRef.of( 1, DocumentType.ofRelational().getFields() ) ),
                    List.of( DocumentType.DOCUMENT_ID, DocumentType.DOCUMENT_DATA ) ) );
            builder.transform( ModelTrait.DOCUMENT, DocumentType.ofId(), false, null );
        }

        call.transformTo( builder.build() );
    }


    private RexNode compoundSortKey( LogicalDocumentSort sort, List<AlgFieldCollation> keys ) {
        List<String> paths = keys.stream().map( key -> ((RexNameRef) sort.fieldExps.get( key.getFieldIndex() )).getName() ).toList();
        var fields = DocumentType.ofRelational().getFields();
        var factory = sort.getCluster().getTypeFactory();
        RexLiteral directions = new RexLiteral(
                PolyList.copyOf( keys.stream().map( key -> PolyBoolean.of( key.direction.isDescending() ) ).toList() ),
                factory.createArrayType( factory.createPolyType( PolyType.BOOLEAN ), keys.size() ), PolyType.ARRAY );
        return new RexCall( DocumentType.ofDoc(), OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_COMPOUND_SORT_KEY ),
                RexIndexRef.of( 0, fields ), RexIndexRef.of( 1, fields ), DocumentUtil.getArrayLiteral( paths, sort.getCluster() ), directions );
    }


    private RexNode sortKey( int index, LogicalDocumentSort sort, NameRefReplacer visitor ) {
        RexNode key = sort.fieldExps.get( index );
        if ( !(key instanceof RexNameRef reference) || reference.names.isEmpty() ) {
            return key.accept( visitor );
        }
        boolean id = DocumentType.DOCUMENT_ID.equals( reference.names.get( 0 ) );
        if ( reference.names.size() == 1 && !id ) {
            return key.accept( visitor );
        }

        // The model transform stores _id separately from _data and serializes both columns as typed JSON.
        List<String> path = id ? reference.names.subList( 1, reference.names.size() ) : reference.names;
        RexIndexRef source = RexIndexRef.of( id ? 0 : 1, DocumentType.ofRelational().getFields() );
        RexNode fields = DocumentUtil.getArrayLiteral( path, sort.getCluster() );
        if ( path.isEmpty() ) {
            return new RexCall( key.getType(), OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_EXPR_QUERY_VALUE ), source, fields );
        }
        boolean descending = sort.collation.getFieldCollations().stream()
                .filter( field -> field.getFieldIndex() == index ).findFirst()
                .map( AlgFieldCollation::getDirection ).map( AlgFieldCollation.Direction::isDescending ).orElse( false );
        return new RexCall( key.getType(), OperatorRegistry.get( QueryLanguage.from( "mongo" ), OperatorName.MQL_SORT_QUERY_VALUE ),
                source, fields, sort.getCluster().getRexBuilder().makeLiteral( descending ) );
    }

}
