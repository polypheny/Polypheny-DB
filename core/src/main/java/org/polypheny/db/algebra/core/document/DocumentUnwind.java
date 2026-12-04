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

package org.polypheny.db.algebra.core.document;

import java.util.List;
import lombok.EqualsAndHashCode;
import lombok.Value;
import lombok.experimental.NonFinal;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgWriter;
import org.polypheny.db.algebra.SingleAlg;
import org.polypheny.db.algebra.metadata.AlgMetadataQuery;
import org.polypheny.db.algebra.polyalg.arguments.BooleanArg;
import org.polypheny.db.algebra.polyalg.arguments.ListArg;
import org.polypheny.db.algebra.polyalg.arguments.PolyAlgArgs;
import org.polypheny.db.algebra.polyalg.arguments.StringArg;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.AlgTraitSet;

@EqualsAndHashCode(callSuper = true)
@Value
@NonFinal
public class DocumentUnwind extends SingleAlg implements DocumentAlg {

    public String path;
    public List<String> pathSegments;
    public boolean preserveNullAndEmptyArrays;
    public Mode mode;

    // Extend operator to execute Unwind mapping rules
    // Mode identify where the operation comes from
    public enum Mode {
        QUERY, MAPPING
    }


    protected DocumentUnwind( AlgCluster cluster, AlgTraitSet traits, AlgNode input, String path ) {
        this( cluster, traits, input, path, List.of( path.split( "\\." ) ), Mode.QUERY, false );
    }


    protected DocumentUnwind( AlgCluster cluster, AlgTraitSet traits, AlgNode input, List<String> pathSegments, boolean preserveNullAndEmptyArrays ) {
        this( cluster, traits, input, String.join( ".", pathSegments ), pathSegments, Mode.MAPPING, preserveNullAndEmptyArrays );
    }


    private DocumentUnwind( AlgCluster cluster, AlgTraitSet traits, AlgNode input, String path, List<String> pathSegments, Mode mode, boolean preserveNullAndEmptyArrays ) {
        super( cluster, traits, input );
        this.path = path;
        this.pathSegments = List.copyOf( pathSegments );
        this.mode = mode;
        this.preserveNullAndEmptyArrays = preserveNullAndEmptyArrays;
    }


    protected static Mode mode( PolyAlgArgs args ) {
        args.validate( true );
        String mode = args.getArg( "mode", StringArg.class ).getArg();
        // Plans without an explicit mode retain the original query behavior.
        return mode == null ? Mode.QUERY : Mode.valueOf( mode );
    }


    protected static List<String> pathSegments( PolyAlgArgs args ) {
        args.validate( true );
        var segments = args.getListArg( "pathSegments", StringArg.class ).map( StringArg::getArg );
        return segments.isEmpty() ? List.of( args.getArg( "path", StringArg.class ).getArg().split( "\\." ) ) : segments;
    }


    @Override
    public PolyAlgArgs bindArguments() {
        var args = new PolyAlgArgs( getPolyAlgDeclaration() ).put( "path", new StringArg( path ) );
        args.put( "mode", new StringArg( mode.name() ) );
        if ( mode == Mode.QUERY ) {
            return args;
        }
        if ( !pathSegments.equals( List.of( path.split( "\\." ) ) ) ) {
            args.put( "pathSegments", new ListArg<>( pathSegments, StringArg::new ) );
        }
        // controls whether a document survives when the unwind field is missing, null, or an empty array.
        return args.put( "preserveNullAndEmptyArrays", new BooleanArg( preserveNullAndEmptyArrays ) );
    }


    @Override
    public String algCompareString() {
        if ( mode == Mode.QUERY ) {
            return getClass().getSimpleName() + "$" + path + "$" + mode + "&";
        }
        // distinguish mapping unwind operations by their input, exact path segments, and preservation setting
        return getClass().getSimpleName() + "$" + input.algCompareString() + "$" + mode + "$"
                + pathSegments.stream().map( segment -> segment.length() + ":" + segment ).toList()
                + "$" + preserveNullAndEmptyArrays + "&";
    }


    @Override
    public double estimateTupleCount( AlgMetadataQuery mq ) {
        return mode == Mode.QUERY ? super.estimateTupleCount( mq )
                : mq.getTupleCount( input ).map( count -> count * 2 ).orElse( Double.MAX_VALUE );
    }


    @Override
    public AlgWriter explainTerms( AlgWriter writer ) {
        // exposes these settings when inspecting the plan
        return super.explainTerms( writer ).item( "path", mode == Mode.QUERY ? path : pathSegments ).item( "mode", mode )
                .itemIf( "preserveNullAndEmptyArrays", preserveNullAndEmptyArrays, mode == Mode.MAPPING );
    }


    @Override
    public DocType getDocType() {
        return DocType.UNWIND;
    }


    @Override
    public boolean isDataModifying() {
        return false;
    }

}
