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

package org.polypheny.db.routing.routers;

import java.util.List;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.catalog.entity.logical.LogicalGraph.EdgeTable;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.languages.QueryLanguage;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.graph.PolyDictionary;
import org.polypheny.db.type.entity.graph.PolyEdge;
import org.polypheny.db.type.entity.graph.PolyEdge.EdgeDirection;
import org.polypheny.db.type.entity.graph.PolyNode;
import org.polypheny.db.type.entity.graph.PolyPath;
import org.polypheny.db.util.Pair;


/** Expands an SQL edge table into a directed one-hop match in the graph model. */
final class EdgeTableScan {

    private EdgeTableScan() {
    }


    static void build( AlgBuilder builder, EdgeTable table ) {
        builder.lpgScan( table.id );
        PolyString source = PolyString.of( "src" );
        PolyString target = PolyString.of( "tgt" );
        PolyString edge = PolyString.of( "e" );
        PolyNode from = new PolyNode( new PolyDictionary(), List.of( PolyString.of( table.sourceLabel ) ), source );
        PolyNode to = new PolyNode( new PolyDictionary(), List.of( PolyString.of( table.targetLabel ) ), target );
        PolyEdge relationship = new PolyEdge( new PolyDictionary(), List.of(), from.id, to.id, EdgeDirection.LEFT_TO_RIGHT, edge );
        PolyPath pattern = PolyPath.create( List.of( Pair.of( source, from ), Pair.of( target, to ) ), List.of( Pair.of( edge, relationship ) ) );

        var factory = builder.getTypeFactory();
        RexBuilder rex = builder.getRexBuilder();
        AlgDataType pathType = factory.createPathType( pattern.getPathType( factory ) );
        RexCall match = call( pathType, OperatorName.CYPHER_PATH_MATCH,
                rex.makeInputRef( factory.createPolyType( PolyType.GRAPH ), 0 ), new RexLiteral( pattern, pathType, PolyType.PATH ) );
        builder.lpgMatch( List.of( match ), List.of( PolyString.of( "p" ) ) );

        RexNode path = rex.makeInputRef( pathType, 0 );
        RexNode sourceNode = call( factory.createPolyType( PolyType.NODE ), OperatorName.CYPHER_EXTRACT_FROM_PATH, path, rex.makeLiteral( source.value ) );
        RexNode targetNode = call( factory.createPolyType( PolyType.NODE ), OperatorName.CYPHER_EXTRACT_FROM_PATH, path, rex.makeLiteral( target.value ) );
        RexNode matchedEdge = call( factory.createPolyType( PolyType.EDGE ), OperatorName.CYPHER_EXTRACT_FROM_PATH, path, rex.makeLiteral( edge.value ) );
        var fields = table.getTupleType().getFields();
        builder.lpgProject( List.of(
                        call( fields.get( 0 ).getType(), OperatorName.CYPHER_EXTRACT_ID, sourceNode ),
                        call( fields.get( 1 ).getType(), OperatorName.CYPHER_EXTRACT_ID, targetNode ),
                        call( fields.get( 2 ).getType(), OperatorName.CYPHER_TYPE, matchedEdge ),
                        rex.makeToJson( call( factory.createPolyType( PolyType.ANY ), OperatorName.CYPHER_EXTRACT_PROPERTIES, matchedEdge ) ),
                        call( fields.get( 4 ).getType(), OperatorName.CYPHER_EXTRACT_ID, matchedEdge ) ),
                table.getTupleType().getFieldNames().stream().map( PolyString::of ).toList() );
    }


    private static RexCall call( AlgDataType type, OperatorName name, RexNode... args ) {
        return new RexCall( type, OperatorRegistry.get( QueryLanguage.from( "cypher" ), name ), List.of( args ) );
    }

}
