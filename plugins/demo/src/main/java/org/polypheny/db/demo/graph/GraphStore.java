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

package org.polypheny.db.demo.graph;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.demo.DemoStore;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.TransactionManager;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class GraphStore extends DemoStore {
    // All the local files path (in the resource directory) together with the node object they represent in the graph DB
    // The .cypherl is a custom file format similar to JSONL where each line is a new Cypher compliant map
    //private final static FileNodePair LABELS = new FileNodePair( "/graph/labels.cypherl", "Label" );
    //private final static FileNodePair PLACES = new FileNodePair( "/graph/places.cypherl", "Place" );

    private final static FileNodePair ARTISTS = new FileNodePair( "/graph/artists.cypherl", "Artist" );
    private final static FileNodePair GENRES = new FileNodePair( "/graph/genres.cypherl", "Genre" );
    private final static FileNodePair AREAS = new FileNodePair( "/graph/areas.cypherl", "Area" );
    //private final static FileNodePair RELEASES = new FileNodePair( "/graph/releases.cypherl", "Release" );
    //private final static FileNodePair RELEASES_GROUP = new FileNodePair( "/graph/releases_group.cypherl", "ReleaseGroup" );
    private final static FileNodePair[] local_files = new FileNodePair[]{ARTISTS, GENRES, AREAS};

    // All relationship pairs between the different nodes in the graph DB
    //private final static RelationshipPair ARTIST_RELEASE = new RelationshipPair( "Artist", "release_id", "Release", "id", "has_release");

    //private final static RelationshipPair ARTIST_BEGIN_AREA = new RelationshipPair( "Artist", "begin_area_id", "Area", "id", "began_in");
    //private final static RelationshipPair ARTIST_END_AREA = new RelationshipPair( "Artist", "end_area_id", "Area", "id", "ended_in");
    //private final static RelationshipPair LABEL_AREA = new RelationshipPair( "Label", "Area", "in_area");
    //private final static RelationshipPair PLACE_AREA = new RelationshipPair( "Place", "Area", "in_area");

    private final static RelationshipPair ARTIST_TO_AREA = new RelationshipPair( "/graph/artist_to_area.jsonl", "Artist", "Area", "CURRENTLY_IN");
    private final static RelationshipPair ARTIST_TO_BEGIN_AREA = new RelationshipPair( "/graph/artist_to_begin_area.jsonl", "Artist", "Area", "STARTED_IN");
    private final static RelationshipPair ARTIST_TO_END_AREA = new RelationshipPair( "/graph/artist_to_end_area.jsonl", "Artist", "Area", "ENDED_IN");
    private final static RelationshipPair ARTIST_TO_GENRE = new RelationshipPair( "/graph/artist_to_genre.jsonl", "Artist", "Genre", "IN");
    private final static RelationshipPair AREA_TO_AREA = new RelationshipPair("/graph/area_to_area.jsonl",  "Area", "Area", "IS_IN" );
    private final static RelationshipPair[] relationship_pairs = new RelationshipPair[]{ARTIST_TO_AREA, ARTIST_TO_BEGIN_AREA, ARTIST_TO_END_AREA, ARTIST_TO_GENRE, AREA_TO_AREA};

    private final FileNodePair[] files;
    private final Function<String, Stream<String>> fileLoader;

    private final TransactionManager transactionManager;


    /**
     * Create a new Neo4j graph store instance
     * @param transactionManager
     * @param local
     */
    public GraphStore( TransactionManager transactionManager, boolean local ) {
        super("demoneo4j", "cypher", DataModel.GRAPH, "neo4j" );
        this.transactionManager = transactionManager;

        if (local) {
            this.files = local_files;
            this.fileLoader = this::getJarFileAsStream;
        }
        else {
            this.files = new FileNodePair[]{};
            this.fileLoader = this::getLocalFileAsStream;
        }
    }


    @Override
    public void setupNamespace( Statement statement ) {
    }


    /**
     * Helper function to create the HTTP body for a Cypher query
     * @param query
     * @return Valid string HTTP body
     * @throws JsonProcessingException
     */
    private String buildBody(String query) throws JsonProcessingException {
        HTTPQuery httpQuery = new HTTPQuery( query, "cypher", this.name );
        ObjectMapper objectMapper = new ObjectMapper();
        return objectMapper.writeValueAsString( httpQuery );
    }

    @Override
    public void loadData() {
        log.info( "Loading graph data" );
        // Build all nodes

        log.info( "Creating graph nodes" );
        for (FileNodePair pair: this.files) {
            try {
                log.debug( "Reading file {}", pair.path() );
                Stream<String> stream = this.fileLoader.apply( pair.path() );
                stream.forEach( line -> {
                    try {
                        String query = String.format( "CREATE (n:%s %s)", pair.node(), line);

                        HttpClient client = HttpClient.newHttpClient();
                        HttpRequest request = HttpRequest.newBuilder()
                                .uri( new URI( "http://localhost:13137/cypher" ) )
                                .header( "Content-Type", "application/json" )
                                .POST( BodyPublishers.ofString( this.buildBody( query ) ) )
                                .build();

                        HttpResponse<String> response = client.send( request, BodyHandlers.ofString() );
                    } catch ( Exception e ) {
                        log.error( "Unable to add {}: {}. {}", pair.node(), "", e.getMessage() );
                    }
                } );
            } catch ( Exception e ) {
                throw new RuntimeException( e );
            }
        }

        log.info( "Creating graph relationships" );
        try {
            for (RelationshipPair pair: relationship_pairs) {
                Stream<String> stream = this.fileLoader.apply( pair.file() );
                List<String> lines = stream.collect( Collectors.toList());

                List<String> cypher_lines = new ArrayList<>();
                for (String line: lines) {
                    Relationship relationship = this.loadJsonFromString( line, Relationship.class );
                    cypher_lines.add( String.format( "{ from_id: \"%s\", to_id: \"%s\" }", relationship.from_id, relationship.to_id ) );
                }

                int CHUNK_SIZE = 100;
                for (int CHUNK_LOWER = 0; CHUNK_LOWER < lines.size(); CHUNK_LOWER += CHUNK_SIZE) {
                    int CHUNK_UPPER = CHUNK_LOWER + CHUNK_SIZE;

                    if (CHUNK_UPPER > lines.size()) {
                        CHUNK_UPPER = lines.size();
                    }

                    List<String> data_chunk = cypher_lines.subList( CHUNK_LOWER, CHUNK_UPPER );
                    String query = String.format( "UNWIND [%s] AS rel MATCH (a:%s { id: rel.from_id }), (b:%s { id: rel.to_id }) CREATE (a)-[:%s]->(b)", String.join( ", ", data_chunk ), pair.from(), pair.to(), pair.name() );
                    log.info( "Executing query {}", query );
                    HttpClient client = HttpClient.newHttpClient();
                    HttpRequest request = HttpRequest.newBuilder()
                            .uri( new URI( "http://localhost:13137/cypher" ) )
                            .header( "Content-Type", "application/json" )
                            .POST( BodyPublishers.ofString( this.buildBody( query ) ) )
                            .build();

                    HttpResponse<String> response = client.send( request, BodyHandlers.ofString() );
                }
            }
        }
        catch ( Exception e ) {
            throw new RuntimeException( e );
        }
    }
}
