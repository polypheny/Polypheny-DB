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

package org.polypheny.db.webui.models.requests;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.stream.IntStream;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.ddl.DocumentMappingUpdate;
import org.polypheny.db.ddl.RelMappingUpdate;
import org.polypheny.db.ddl.RelToDocumentMappingUpdate;
import org.polypheny.db.webui.models.mapping.MappingModel;


public final class MappingRequest {

    private MappingRequest() {
    }

    private static List<RelMappingUpdate.ColumnUpdate> toColumns( List<MappingModel.RelColumn> columns ) {
        return columns == null ? null : columns.stream().map( column -> column == null ? null : column.toColumnUpdate() ).toList();
    }

    // converts the API constant-column DTOs into core RelMappingUpdate.ConstantColumn objects
    private static List<RelMappingUpdate.ConstantColumn> toConstants( List<MappingModel.ConstantColumn> constants ) {
        // creates a new list of backend objects from the already-parsed request objects
        return constants == null ? null : IntStream.range( 0, constants.size() )
                .mapToObj( index -> constants.get( index ) == null ? null : constants.get( index ).toCommand( "constants." + index ) ).toList();
    }


    private static List<RelToDocumentMappingUpdate.ColumnField> toDocumentColumns( List<MappingModel.RelToDocumentColumn> columns ) {
        return columns == null ? null : IntStream.range( 0, columns.size() )
                .mapToObj( index -> columns.get( index ) == null ? null : columns.get( index ).toCommand( index ) ).toList();
    }


    private static List<DocumentConstantMappingRule> toDocumentConstants( List<MappingModel.DocumentConstant> constants ) {
        return constants == null ? null : IntStream.range( 0, constants.size() )
                .mapToObj( index -> constants.get( index ) == null ? null : constants.get( index ).toCommand( index ) ).toList();
    }


    public record RelToDocumentDraftRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                             @JsonProperty(value = "sourceAllocationId", required = true) long sourceAllocationId,
                                             @JsonProperty(value = "targetNamespaceId", required = true) long targetNamespaceId ) {
    }


    public record RelToDocumentValidationRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                                  @JsonProperty(value = "expectedRevision", required = true) String expectedRevision,
                                                  @JsonProperty(value = "column", required = true) MappingModel.RelToDocumentColumn column,
                                                  Long mappingId, Long sourceAllocationId, Long targetNamespaceId ) {
    }


    public record RelToDocumentCreateRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                              @JsonProperty(value = "sourceAllocationId", required = true) long sourceAllocationId,
                                              @JsonProperty(value = "targetNamespaceId", required = true) long targetNamespaceId,
                                              @JsonProperty(value = "expectedRevision", required = true) String expectedRevision,
                                              @JsonProperty(value = "mappingName", required = true) String mappingName,
                                              @JsonProperty(value = "logicalCollectionName", required = true) String logicalCollectionName,
                                              @JsonProperty(value = "columns", required = true) List<MappingModel.RelToDocumentColumn> columns,
                                              @JsonProperty(value = "constants", required = true) List<MappingModel.DocumentConstant> constants ) {

        public RelToDocumentMappingUpdate toCommand() {
            return new RelToDocumentMappingUpdate( adapterId, -1, expectedRevision, mappingName, logicalCollectionName, targetNamespaceId,
                    sourceAllocationId, toDocumentColumns( columns ), toDocumentConstants( constants ) );
        }
    }


    public record RelToDocumentUpdateRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                              @JsonProperty(value = "mappingId", required = true) long mappingId,
                                              @JsonProperty(value = "expectedRevision", required = true) String expectedRevision,
                                              @JsonProperty(value = "mappingName", required = true) String mappingName,
                                              @JsonProperty(value = "logicalCollectionName", required = true) String logicalCollectionName,
                                              @JsonProperty(value = "columns", required = true) List<MappingModel.RelToDocumentColumn> columns,
                                              @JsonProperty(value = "constants", required = true) List<MappingModel.DocumentConstant> constants,
                                              Long targetNamespaceId ) {

        public RelToDocumentMappingUpdate toCommand( long sourceAllocationId ) {
            return new RelToDocumentMappingUpdate( adapterId, mappingId, expectedRevision, mappingName, logicalCollectionName, targetNamespaceId,
                    sourceAllocationId, toDocumentColumns( columns ), toDocumentConstants( constants ) );
        }
    }


    public record ListRequest( @JsonProperty(value = "adapterIds", required = true) List<Long> adapterIds ) {
    }


    public record OverviewRequest( Long adapterId, Long targetEntityId ) {
    }


    public record MappingIdRequest( @JsonProperty(value = "mappingId", required = true) long mappingId ) {
    }


    public record RelDraftRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                 @JsonProperty(value = "targetEntityId", required = true) long targetEntityId, Long existingTargetEntityId, Long sourceAllocationId ) {
    }


    public record RemoveRequest( @JsonProperty(value = "mappingId", required = true) long mappingId,
                                 @JsonProperty(value = "expectedRevision", required = true) String expectedRevision ) {
    }


    public record RelCreateRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                 @JsonProperty(value = "targetEntityId", required = true) long targetEntityId,
                                 @JsonProperty(value = "expectedRevision", required = true) String expectedRevision,
                                 @JsonProperty(value = "mappingName", required = true) String mappingName,
                                 @JsonProperty(value = "logicalTableName", required = true) String logicalTableName,
                                 @JsonProperty(value = "columns", required = true) List<MappingModel.RelColumn> columns,
                                 Long targetNamespaceId, Long existingTargetEntityId, Long sourceAllocationId, List<MappingModel.ConstantColumn> constants ) {

        // Create object containing UI changes for backend
        public RelMappingUpdate toCommand() {
            return new RelMappingUpdate( adapterId, -1, expectedRevision, mappingName, logicalTableName, toColumns( columns ), targetNamespaceId, existingTargetEntityId, sourceAllocationId, toConstants( constants ) );
        }

    }


    public record DetailRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                 @JsonProperty(value = "mappingId", required = true) long mappingId ) {
    }


    public record RelValidationRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                     @JsonProperty(value = "expectedRevision", required = true) String expectedRevision,
                                     @JsonProperty(value = "columns", required = true) List<MappingModel.RelColumn> columns,
                                     Long mappingId, Long targetEntityId, Long existingTargetEntityId, Long sourceAllocationId ) {

        public List<RelMappingUpdate.ColumnUpdate> toColumns() {
            return MappingRequest.toColumns( columns );
        }
    }


    public record RelUpdateRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                 @JsonProperty(value = "mappingId", required = true) long mappingId,
                                 @JsonProperty(value = "expectedRevision", required = true) String expectedRevision,
                                 @JsonProperty(value = "mappingName", required = true) String mappingName,
                                 @JsonProperty(value = "logicalTableName", required = true) String logicalTableName,
                                 @JsonProperty(value = "columns", required = true) List<MappingModel.RelColumn> columns,
                                 Long targetNamespaceId, List<MappingModel.ConstantColumn> constants ) {

        // Create object containing UI changes for backend
        public RelMappingUpdate toCommand() {
            return new RelMappingUpdate( adapterId, mappingId, expectedRevision, mappingName, logicalTableName, toColumns( columns ), targetNamespaceId, null, null, toConstants( constants ) );
        }

    }


    public record DocumentDraftRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                        @JsonProperty(value = "sourceEntityId", required = true) long sourceEntityId, Long sourceAllocationId, Long existingTargetEntityId ) {
    }


    public record DocumentSchemaRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                         @JsonProperty(value = "sampleSize", required = true) int sampleSize,
                                         Long mappingId, Long sourceEntityId, Long sourceAllocationId, String expectedRevision ) {
    }


    public record DocumentCreateRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                         @JsonProperty(value = "sourceEntityId", required = true) long sourceEntityId,
                                         @JsonProperty(value = "expectedRevision", required = true) String expectedRevision,
                                         @JsonProperty(value = "mappingName", required = true) String mappingName,
                                         @JsonProperty(value = "logicalCollectionName", required = true) String logicalCollectionName,
                                         @JsonProperty(value = "targetNamespaceId", required = true) long targetNamespaceId,
                                         Long sourceAllocationId, Long existingTargetEntityId, MappingModel.DocumentRules documentRules ) {
        // Create object containing UI changes for backend
        public DocumentMappingUpdate toCommand() {
            return new DocumentMappingUpdate( adapterId, -1, expectedRevision, mappingName, logicalCollectionName,
                    targetNamespaceId, existingTargetEntityId, sourceAllocationId, documentRules == null ? null : documentRules.toCommand() );
        }

    }


    public record DocumentUpdateRequest( @JsonProperty(value = "adapterId", required = true) long adapterId,
                                         @JsonProperty(value = "mappingId", required = true) long mappingId,
                                         @JsonProperty(value = "expectedRevision", required = true) String expectedRevision,
                                         @JsonProperty(value = "mappingName", required = true) String mappingName,
                                         @JsonProperty(value = "logicalCollectionName", required = true) String logicalCollectionName,
                                         Long targetNamespaceId, MappingModel.DocumentRules documentRules ) {
        // Create object containing UI changes for backend
        public DocumentMappingUpdate toCommand() {
            return new DocumentMappingUpdate( adapterId, mappingId, expectedRevision, mappingName, logicalCollectionName, targetNamespaceId, null, null, documentRules == null ? null : documentRules.toCommand() );
        }

    }

}
