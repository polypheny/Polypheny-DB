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

package org.polypheny.db.catalog.snapshot.impl;

import com.google.common.collect.ImmutableMap;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import lombok.EqualsAndHashCode;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.Nullable;
import org.polypheny.db.catalog.catalogs.LogicalCatalog;
import org.polypheny.db.catalog.catalogs.LogicalDocumentCatalog;
import org.polypheny.db.catalog.entity.logical.LogicalCollection;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.logistic.Pattern;
import org.polypheny.db.catalog.snapshot.LogicalDocSnapshot;

@Slf4j
@EqualsAndHashCode
public class LogicalDocSnapshotImpl implements LogicalDocSnapshot {

    private final ImmutableMap<Long, LogicalNamespace> namespaces;
    private final ImmutableMap<Long, LogicalCollection> collections;
    @EqualsAndHashCode.Exclude // Derived from namespaces and the ordered collection lists.
    private final ImmutableMap<Long, Map<String, LogicalCollection>> collectionNames;
    private final ImmutableMap<Long, List<LogicalCollection>> namespaceCollections;


    public LogicalDocSnapshotImpl( Map<Long, LogicalDocumentCatalog> catalogs ) {
        this.namespaces = ImmutableMap.copyOf( catalogs.values().stream().collect( Collectors.toMap( n -> n.getLogicalNamespace().id, LogicalCatalog::getLogicalNamespace ) ) );
        this.collections = ImmutableMap.copyOf( catalogs.values().stream().flatMap( c -> c.getCollections().values().stream() ).collect( Collectors.toMap( c -> c.id, c -> c ) ) );
        this.namespaceCollections = ImmutableMap.copyOf( catalogs.values().stream().collect( Collectors.toMap( c -> c.getLogicalNamespace().id, c -> List.copyOf( c.getCollections().values() ) ) ) );
        ImmutableMap.Builder<Long, Map<String, LogicalCollection>> names = ImmutableMap.builder();
        namespaceCollections.forEach( ( id, entries ) -> names.put( id, indexNames( entries, namespaces.get( id ).caseSensitive ) ) );
        this.collectionNames = names.build();
    }


    private static Map<String, LogicalCollection> indexNames( List<LogicalCollection> collections, boolean caseSensitive ) {
        Map<String, LogicalCollection> names = caseSensitive ? new HashMap<>() : new TreeMap<>( String.CASE_INSENSITIVE_ORDER );
        Set<String> caseVariants = new HashSet<>();
        for ( LogicalCollection collection : collections ) {
            // Keep the first case-insensitive match, but still reject any repeated exact spelling.
            LogicalCollection previous = names.putIfAbsent( collection.name, collection );
            if ( previous != null && (previous.name.equals( collection.name ) || !caseVariants.add( collection.name )) ) {
                throw new GenericRuntimeException( "A collection of documents called '" + collection.name + "' already exists." );
            }
        }
        return Collections.unmodifiableMap( names );
    }


    @Override
    public @NonNull Optional<LogicalCollection> getCollection( long id ) {
        return Optional.ofNullable( collections.get( id ) );
    }


    @Override
    public @NonNull List<LogicalCollection> getCollections( long namespaceId, @Nullable Pattern namePattern ) {
        List<LogicalCollection> collections = Optional.ofNullable( namespaceCollections.get( namespaceId ) ).orElse( List.of() );

        if ( namePattern == null ) {
            return collections;
        }

        return collections.stream().filter( c -> namespaces.get( c.namespaceId ).caseSensitive
                ? c.name.matches( namePattern.toRegex() )
                : c.name.toLowerCase().matches( namePattern.toLowerCase().toRegex() ) ).toList();
    }


    @Override
    public @NonNull List<LogicalCollection> getCollections( @Nullable Pattern namespacePattern, @Nullable Pattern namePattern ) {
        List<LogicalNamespace> namespaces = this.namespaces.values().asList();

        if ( namespacePattern != null ) {
            namespaces = namespaces.stream().filter( n -> n.caseSensitive
                    ? n.name.matches( namespacePattern.toRegex() )
                    : n.name.toLowerCase().matches( namespacePattern.toLowerCase().toRegex() ) ).toList();
        }

        return namespaces.stream().flatMap( n -> getCollections( n.id, namePattern ).stream() ).toList();
    }


    @Override
    public @NonNull Optional<LogicalCollection> getCollection( long namespaceId, String name ) {
        Map<String, LogicalCollection> names = collectionNames.get( namespaceId );
        return names == null || name == null ? Optional.empty() : Optional.ofNullable( names.get( name ) );
    }


}
