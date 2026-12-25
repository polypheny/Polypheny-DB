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

package org.polypheny.db.webui.models.mapping;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.extern.slf4j.Slf4j;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.adapter.DataSource;
import org.polypheny.db.adapter.RelationalDataSource.ExportedColumn;
import org.polypheny.db.algebra.mapping.RuleRepository;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeSystem;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.mapping.SchemaMappingManager;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentConstantMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.DocumentFieldMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.MappingValueType;
import org.polypheny.db.catalog.entity.mapping.rules.RuleFieldsAccessor;
import org.polypheny.db.catalog.entity.mapping.rules.RelColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentConvertColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RelToDocumentCopyColumnMappingRule;
import org.polypheny.db.catalog.entity.mapping.rules.RuleDefinition;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.exceptions.MappingError;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.MappingKind;
import org.polypheny.db.catalog.mapping.DocumentMappingState;
import org.polypheny.db.catalog.mapping.RelMappingState;
import org.polypheny.db.catalog.mapping.RelToDocumentMappingState;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.ddl.DocumentMappingUpdate;
import org.polypheny.db.ddl.RelMappingUpdate;
import org.polypheny.db.ddl.RelToDocumentMappingUpdate;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.catalog.mapping.validation.RelToDocumentConversions;

/**
 * MappingModel defines the mapping data the backend sends to the frontend:
 * Summary - brief mapping information used by adapter cards and the sidebar.
 * ListResponse - groups summaries by adapter.
 * RelDetail - supplies data for relational mapping editor.
 * DocumentDetail - supplies data for document mapping editor.
 * Error - supplies error messages, field errors and blocking dependencies.
 */
@Slf4j
public final class MappingModel {

    private MappingModel() {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record RelColumn( @JsonProperty(value = "logicalColumnId", required = true) long logicalColumnId,
                             @JsonProperty(value = "logicalName", required = true) String logicalName, Boolean included, PolyType targetType, Boolean targetNullable,
                             Integer targetPrecision, Integer targetScale, String ruleType, @JsonProperty JsonNode defaultValue, Boolean errorAsDefault ) {

        // convert this API object into the object used by a backend operation
        public RelMappingUpdate.ColumnUpdate toColumnUpdate() {
            return new RelMappingUpdate.ColumnUpdate( logicalColumnId, logicalName, included, targetType, targetNullable,
                    targetPrecision, targetScale, ruleType, MappingValueConverter.toPolyValue( defaultValue, "columns." + logicalColumnId + ".defaultValue" ), Boolean.TRUE.equals( errorAsDefault ) );
        }
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record RelConversionValidation( List<ColumnCheck> columns ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record ColumnCheck( long logicalColumnId, int checkedRecords, int defaultedRecords, List<ConversionFailure> errors ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record FieldCheck( int checkedRecords, int defaultedRecords, List<ConversionFailure> errors ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record ConversionFailure( int recordNumber, Error error ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record Summary( long mappingId, long adapterId, String adapterName, String mappingName,
                           String namespaceName, String logicalTableName, boolean editable, String readOnlyReason,
                           MappingKind kind, Long sourceEntityId, long targetEntityId, DataModel sourceModel, DataModel targetModel,
                           List<PhysicalSource> physicalSources, String revision, boolean removable, String removalBlockedReason, boolean removesTarget ) {

        public static Summary from( RelToDocumentMappingState state ) {
            var p = state.physical();
            return new Summary( state.mapping().id(), state.adapter().id, state.adapter().uniqueName, state.mapping().name(),
                    state.namespace().name, state.collection().name, state.editable(), state.readOnlyReason(),
                    state.mapping().kind(), null, state.collection().id, state.mapping().sourceModel(), state.mapping().targetModel(),
                    List.of( new PhysicalSource( p.allocationId, p.id, p.namespaceName, p.name ) ), state.revision(),
                    state.removable(), state.removalBlockedReason(), true );
        }

        public static Summary from( DocumentMappingState state ) {
            var p = state.physical();
            return new Summary( state.mapping().id(), state.adapter().id, state.adapter().uniqueName, state.mapping().name(),
                    state.namespace().name, state.collection().name, state.editable(), state.readOnlyReason(),
                    state.mapping().kind(), null, state.collection().id, DataModel.DOCUMENT, DataModel.DOCUMENT,
                    List.of( new PhysicalSource( p.allocationId, p.id, p.namespaceName, p.name ) ), state.revision(), state.removable(), state.removalBlockedReason(), state.fixedTargetEntityId() == null );
        }

        public static Summary from( RelMappingState state ) {
            return new Summary( state.mapping().id(), state.adapter().id, state.adapter().uniqueName, state.mapping().name(),
                    state.namespace().name, state.table().name, state.editable(), state.readOnlyReason(),
                    state.mapping().kind(), state.mapping().sourceEntityId(), state.mapping().targetEntityId(), state.mapping().sourceModel(), state.mapping().targetModel(),
                    state.physicalTables().stream().map( p -> new PhysicalSource( p.allocationId, p.id, p.namespaceName, p.name ) ).toList(), state.revision(),
                    state.removable(), state.removalBlockedReason(), state.fixedTargetEntityId() == null );
        }

    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record AdapterMappings( long adapterId, String adapterName, List<Summary> mappings ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record ListResponse( List<AdapterMappings> adapters ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record OverviewResponse( List<Summary> mappings, List<DataModel> dataModels, List<DataModel> adapterSourceModels ) {

        public OverviewResponse( List<Summary> mappings, List<DataModel> adapterSourceModels ) {
            this( mappings, List.of( DataModel.values() ), adapterSourceModels );
        }

    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record RelSource( long adapterId, String adapterName, long targetEntityId, String namespaceName, String logicalTableName, MappingKind kind, long sourceAllocationId ) {

        public static RelSource from( RelationalSource source ) {
            return new RelSource( source.adapterId(), source.adapterName(), source.sourceEntityId(), source.physicalSource().namespaceName(),
                    source.physicalSource().physicalName(), MappingKind.PHYSICAL_TO_LOGICAL, source.sourceAllocationId() );
        }

        public static RelSource from( RelMappingState state ) {
            var physical = state.physicalTables().get( 0 );
            return new RelSource( state.adapter().id, state.adapter().uniqueName, state.table().id, physical.namespaceName, physical.name, state.mapping().kind(), physical.allocationId );
        }

    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record RelSourcesResponse( List<RelSource> sources ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record PhysicalSource( long allocationId, long physicalEntityId, String namespaceName, String physicalName ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record PhysicalColumnReference( long allocationId, long physicalEntityId, long physicalColumnId, String physicalName, int physicalPosition,
                                           String typeDisplay, boolean nullable, PolyType type, Integer precision, Integer scale, boolean primary ) {
    }


    private record SourceTable( long adapterId, String schema, String table ) {

        Set<String> primaryColumns( Catalog catalog, Snapshot snapshot ) {
            return exportedColumns().map( columns -> columns.stream().filter( ExportedColumn::primary )
                    .map( ExportedColumn::physicalColumnName ).collect( Collectors.toSet() ) )
                    .orElseGet( () -> persistedPrimaryColumns( catalog, snapshot ) );
        }


        private Optional<List<ExportedColumn>> exportedColumns() {
            try {
                return AdapterManager.getInstance().getSource( adapterId ).filter( DataSource::supportsRelational )
                        .flatMap( source -> matchingExport( source.asRelationalDataSource().getExportedColumnsFresh() ) );
            } catch ( RuntimeException e ) {
                log.debug( "Could not read primary key metadata for source {}.{} on adapter {}", schema, table, adapterId, e );
                return Optional.empty();
            }
        }


        private Optional<List<ExportedColumn>> matchingExport( Map<String, List<ExportedColumn>> exports ) {
            var matchingTables = exports.entrySet().stream().filter( entry -> entry.getValue() != null && !entry.getValue().isEmpty() )
                    .filter( entry -> table.equals( entry.getKey() ) || table.equals( entry.getValue().get( 0 ).physicalTableName() ) )
                    .map( Map.Entry::getValue ).toList();
            var matchingSchemas = matchingTables.stream().filter( columns -> Objects.equals( schema, columns.get( 0 ).physicalSchemaName() ) ).toList();
            // CSV exports are keyed by table name. Their schema value is the file name, while existing allocations can use the logical namespace.
            var candidates = matchingSchemas.isEmpty() ? matchingTables : matchingSchemas;
            return candidates.size() == 1 ? Optional.of( candidates.get( 0 ) ) : Optional.empty();
        }


        /**
         * reads the source key saved in PhysicalTable.uniqueFieldIds
         * and resolves those IDs to source column names
         */
        private Set<String> persistedPrimaryColumns( Catalog catalog, Snapshot snapshot ) {
            // The first allocation of an imported table identifies its source.
            return catalog.getAdapterCatalog( adapterId ).stream().flatMap( adapter -> adapter.getPhysicals().values().stream() )
                    .filter( PhysicalTable.class::isInstance ).map( PhysicalTable.class::cast )
                    .filter( physical -> Objects.equals( schema, physical.namespaceName ) && table.equals( physical.name ) )
                    .filter( physical -> snapshot.alloc().getFromLogical( physical.logicalId ).stream()
                            .noneMatch( allocation -> allocation.id < physical.allocationId ) )
                    .min( Comparator.comparingLong( physical -> physical.allocationId ) )
                    .map( physical -> {
                        List<Long> sourceIds = physical.getPrimaryColumns();
                        return physical.columns.stream().filter( column -> sourceIds.contains( column.id ) )
                                .map( column -> column.name ).collect( Collectors.toSet() );
                    } ).orElseGet( Set::of );
        }
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record Column( long logicalColumnId, String logicalName, int logicalPosition, String typeDisplay, boolean nullable,
                          List<PhysicalColumnReference> physicalReferences, boolean included, PolyType type, List<PolyType> targetTypeOptions,
                          Integer precision, Integer scale ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record TypeParameters( Integer minPrecision, Integer maxPrecision, Integer defaultPrecision, Integer maxScale, Integer defaultScale ) {

        static TypeParameters from( PolyType type ) {
            var system = AlgDataTypeSystem.DEFAULT;
            int defaultPrecision = system.getDefaultPrecision( type );
            int maxPrecision = system.getMaxPrecision( type );
            int minPrecision = type == PolyType.TIME || type == PolyType.TIMESTAMP ? 0 : 1;
            return new TypeParameters( minPrecision, maxPrecision < 0 ? null : maxPrecision, defaultPrecision < 0 ? null : defaultPrecision,
                    type.allowsScale() ? system.getMaxScale( type ) : null, type.allowsScale() ? type.getDefaultScale() : null );
        }
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record ConstantColumn( Long logicalColumnId, String logicalName, @JsonProperty JsonNode value ) {

        public RelMappingUpdate.ConstantColumn toCommand( String key ) {
            return new RelMappingUpdate.ConstantColumn( logicalColumnId, logicalName, MappingValueConverter.toPolyValue( value, key + ".value" ) );
        }

        public static ConstantColumn from( RelMappingUpdate.ConstantColumn constant ) {
            return new ConstantColumn( constant.logicalColumnId(), constant.logicalName(), MappingValueConverter.toJsonValue( constant.value() ) );
        }
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record DocumentRules( DocumentMappingUpdate.Mode mode, List<DocumentField> fields, Boolean includeEmptyDocuments ) {

        public DocumentRules {
            includeEmptyDocuments = includeEmptyDocuments == null || includeEmptyDocuments;
        }

        public DocumentMappingUpdate.Rules toCommand() {
            int offset = mode == DocumentMappingUpdate.Mode.ENTIRE_DOCUMENT ? 1 : 0;
            return new DocumentMappingUpdate.Rules( mode, fields == null ? null : IntStream.range( 0, fields.size() )
                    .mapToObj( index -> fields.get( index ) == null ? null : fields.get( index ).toCommand( index + offset ) ).toList(), includeEmptyDocuments );
        }

        public static DocumentRules from( DocumentMappingUpdate.Rules rules ) {
            return new DocumentRules( rules.mode(), rules.fields().stream().map( DocumentField::from ).toList(), rules.includeEmptyDocuments() );
        }

        public static DocumentRules from( List<MappingRule> rules ) {
            return from( DocumentMappingUpdate.Rules.from( rules ) );
        }
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record DocumentField( String type, List<String> sourcePath, List<String> targetPath,
                                 PolyType targetType, Integer precision, Integer scale,
                                 @JsonProperty JsonNode value, @JsonProperty JsonNode defaultValue,
                                 @JsonInclude(JsonInclude.Include.NON_DEFAULT) Boolean errorAsDefault ) {

        public DocumentField {
            sourcePath = sourcePath == null ? List.of() : List.copyOf( sourcePath );
            targetPath = targetPath == null ? List.of() : List.copyOf( targetPath );
            errorAsDefault = Boolean.TRUE.equals( errorAsDefault );
        }

        public DocumentMappingUpdate.Field toCommand( int index ) {
            String key = "rules." + index;
            return new DocumentMappingUpdate.Field( type, sourcePath, targetPath, targetType, precision, scale,
                    MappingValueConverter.toPolyValue( value, key + ".value" ), MappingValueConverter.toPolyValue( defaultValue, key + ".defaultValue" ), errorAsDefault );
        }

        public static DocumentField from( DocumentMappingUpdate.Field field ) {
            return new DocumentField( field.type(), field.sourcePath(), field.targetPath(), field.targetType(), field.precision(), field.scale(),
                    MappingValueConverter.toJsonValue( field.value() ), MappingValueConverter.toJsonValue( field.defaultValue() ), field.errorAsDefault() );
        }
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record RuleOption( String type, String label, Set<PolyType> supportedTargetTypes,
                              Set<MappingValueType> supportedDefaultTypes, Set<MappingValueType> supportedConstantTypes,
                              boolean targetPathOptional, boolean allowsChildOverrides ) {

        public static RuleOption from( RuleDefinition<?> definition ) {
            return new RuleOption( definition.id(), definition.label(), definition.supportedTargetTypes(),
                    definition.supportedDefaultTypes(), definition.supportedConstantTypes(), definition.targetPathOptional(), definition.allowsChildOverrides() );
        }
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record Rule( String type, Long targetLogicalColumnId, JsonNode defaultValue, @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean errorAsDefault ) {

        public static Rule from( MappingRule rule ) {
            String type = RuleRepository.definitionFor( rule.getClass() ).map( RuleDefinition::id ).orElseGet( () -> rule.getClass().getSimpleName() );
            return new Rule( type,
                    RuleFieldsAccessor.getTargetLogicalColumnId( rule ),
                    MappingValueConverter.toJsonValue( RuleFieldsAccessor.getDefaultValue( rule ) ),
                    RuleFieldsAccessor.isErrorAsDefault( rule ) );
        }

    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record Validation( int mappingNameMaxLength, int identifierMaxLength, String identifierPattern,
                              String mappingNameMessage, String identifierMessage ) {

        public static Validation current() {
            return new Validation( SchemaMappingManager.MAPPING_NAME_MAX_LENGTH, SchemaMappingManager.IDENTIFIER_MAX_LENGTH,
                    SchemaMappingManager.IDENTIFIER_PATTERN, SchemaMappingManager.mappingNameMessage(), SchemaMappingManager.identifierMessage() );
        }

    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record RelDetail( long mappingId, long adapterId, String adapterName, String mappingName,
                          String namespaceName, String logicalTableName, boolean editable, String readOnlyReason,
                          String revision, long namespaceId, boolean namespaceCaseSensitive, List<Column> columns,
                          List<PhysicalSource> physicalSources, MappingKind kind, Long sourceEntityId, long targetEntityId,
                          DataModel sourceModel, DataModel targetModel, List<Rule> rules, Validation validation, List<RuleOption> availableRules,
                          boolean removable, String removalBlockedReason, boolean removesTarget, Long fixedTargetEntityId, List<Column> targetColumns,
                          Map<PolyType, TypeParameters> typeParameters, Map<Long, String> excludedColumnRules, List<ConstantColumn> constants ) {

        public static RelDetail from( RelMappingState state, Catalog catalog ) {
            var snapshot = catalog.getSnapshot();
            Map<SourceTable, Set<String>> primaryColumns = new HashMap<>();
            Map<Long, Set<String>> primaryColumnsByPhysicalId = new HashMap<>();
            for ( var physical : state.physicalTables() ) {
                var source = new SourceTable( physical.adapterId, physical.namespaceName, physical.name );
                primaryColumnsByPhysicalId.put( physical.id, primaryColumns.computeIfAbsent( source, key -> key.primaryColumns( catalog, snapshot ) ) );
            }
            List<Column> columns = state.sourceColumns().stream().map( column -> new Column(
                    column.id, column.name, column.position,
                    AlgDataTypeFactory.DEFAULT.createTypeWithNullability( column.getAlgDataType( AlgDataTypeFactory.DEFAULT ), true ).getFullTypeString(),
                    column.nullable,
                    state.physicalTables().stream().flatMap( physical -> physical.columns.stream().filter( c -> c.id == column.id )
                            .map( c -> new PhysicalColumnReference( physical.allocationId, physical.id, c.id, c.name, c.position,
                                    c.getAlgDataType( AlgDataTypeFactory.DEFAULT ).getFullTypeString(), c.nullable, c.type, c.length, c.scale,
                                    primaryColumnsByPhysicalId.get( physical.id ).contains( c.name ) ) ) ).toList(),
                    state.isIncluded( column.id ), column.type, state.targetTypeOptions( column ), column.length, column.scale ) ).toList();
            Map<PolyType, TypeParameters> typeParameters = columns.stream().flatMap( column -> column.targetTypeOptions().stream() )
                    .filter( PolyType::allowsPrec ).distinct()
                    .collect( Collectors.toMap( type -> type, TypeParameters::from ) );
            return new RelDetail( state.mapping().id(), state.adapter().id, state.adapter().uniqueName, state.mapping().name(),
                    state.namespace().name, state.table().name, state.editable(), state.readOnlyReason(), state.revision(),
                    state.namespace().id, state.namespace().caseSensitive, columns,
                    state.physicalTables().stream().map( p -> new PhysicalSource( p.allocationId, p.id, p.namespaceName, p.name ) ).toList(),
                    state.mapping().kind(), state.mapping().sourceEntityId(), state.mapping().targetEntityId(), state.mapping().sourceModel(), state.mapping().targetModel(),
                    state.mapping().rules().stream().map( Rule::from ).toList(), Validation.current(),
                    RuleRepository.definitions().stream().filter( definition -> RelColumnMappingRule.class.isAssignableFrom( definition.ruleClass() ) )
                            .map( RuleOption::from ).toList(),
                    state.removable(), state.removalBlockedReason(),
                    state.fixedTargetEntityId() == null, state.fixedTargetEntityId(),
                    state.targetColumns().stream().map( column -> new Column(
                            column.id, column.name, column.position, AlgDataTypeFactory.DEFAULT.createTypeWithNullability( column.getAlgDataType( AlgDataTypeFactory.DEFAULT ), true ).getFullTypeString(),
                            column.nullable, List.of(), true, column.type, List.of(), column.length, column.scale ) ).toList(),
                    typeParameters, state.mapping().excludedColumnRules(), state.constants().stream().map( ConstantColumn::from ).toList() );
        }

    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record Error( String code, String message, Map<String, String> fieldErrors, List<String> blockingEntities ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record DocumentDetail( long mappingId, long adapterId, String adapterName, String mappingName, long namespaceId, String namespaceName,
                                  boolean namespaceCaseSensitive, String logicalCollectionName, long targetEntityId, long sourceAllocationId,
                                  DataModel sourceModel, DataModel targetModel, MappingKind kind, List<PhysicalSource> physicalSources,
                                  List<Rule> rules, String revision, boolean editable, String readOnlyReason,
                                  boolean removable, String removalBlockedReason, Long fixedTargetEntityId, Validation validation,
                                  DocumentRules documentRules, List<PolyType> targetTypeOptions, Map<String, TypeParameters> typeParameters,
                                  List<RuleOption> availableRules ) {

        public static DocumentDetail from( DocumentMappingState state ) {
            var p = state.physical();
            var definitions = RuleRepository.definitions().stream()
                    .filter( definition -> DocumentFieldMappingRule.class.isAssignableFrom( definition.ruleClass() ) ).toList();
            var targetTypes = definitions.stream().flatMap( definition -> definition.supportedTargetTypes().stream() ).distinct().toList();
            return new DocumentDetail( state.mapping().id(), state.adapter().id, state.adapter().uniqueName, state.mapping().name(),
                    state.namespace().id, state.namespace().name, state.namespace().caseSensitive, state.collection().name,
                    state.mapping().targetEntityId(), p.allocationId, DataModel.DOCUMENT, DataModel.DOCUMENT, state.mapping().kind(),
                    List.of( new PhysicalSource( p.allocationId, p.id, p.namespaceName, p.name ) ),
                    state.mapping().rules().stream().map( Rule::from ).toList(), state.revision(), state.editable(), state.readOnlyReason(),
                    state.removable(), state.removalBlockedReason(), state.fixedTargetEntityId(), Validation.current(),
                    DocumentRules.from( DocumentMappingUpdate.Rules.from( state.mapping() ) ), targetTypes,
                    targetTypes.stream().filter( PolyType::allowsPrec ).collect( Collectors.toMap( Enum::name, TypeParameters::from ) ),
                    definitions.stream().map( RuleOption::from ).toList() );
        }

    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record DocumentSource( long adapterId, String adapterName, long sourceEntityId, long sourceAllocationId,
                                  String namespaceName, String physicalName ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record DocumentSourcesResponse( List<DocumentSource> sources ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record RelToDocumentColumn( @JsonProperty(value = "sourceColumnId", required = true) long sourceColumnId,
                                       @JsonProperty(value = "targetPath", required = true) List<String> targetPath,
                                       Boolean excluded, PolyType targetType, Integer precision, Integer scale,
                                       @JsonProperty JsonNode defaultValue, Boolean errorAsDefault ) {

        public RelToDocumentMappingUpdate.ColumnField toCommand( int index ) {
            String key = "columns." + index;
            return new RelToDocumentMappingUpdate.ColumnField( sourceColumnId, checkedTargetPath( targetPath, key ), Boolean.TRUE.equals( excluded ), targetType,
                    precision, scale, MappingValueConverter.toPolyValue( defaultValue, key + ".defaultValue" ), Boolean.TRUE.equals( errorAsDefault ) );
        }

        public static RelToDocumentColumn from( RelToDocumentMappingUpdate.ColumnField field ) {
            return new RelToDocumentColumn( field.sourceColumnId(), field.targetPath(), field.excluded(), field.targetType(), field.precision(),
                    field.scale(), MappingValueConverter.toJsonValue( field.defaultValue() ), field.errorAsDefault() );
        }
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record DocumentConstant( @JsonProperty(value = "targetPath", required = true) List<String> targetPath,
                                    @JsonProperty(value = "value", required = true) JsonNode value ) {

        public DocumentConstantMappingRule toCommand( int index ) {
            String key = "constants." + index;
            return new DocumentConstantMappingRule( checkedTargetPath( targetPath, key ), MappingValueConverter.toPolyValue( value, key + ".value" ) );
        }

        public static DocumentConstant from( DocumentConstantMappingRule rule ) {
            return new DocumentConstant( rule.targetPath(), MappingValueConverter.toJsonValue( rule.value() ) );
        }
    }


    private static List<String> checkedTargetPath( List<String> path, String key ) {
        if ( path == null || path.stream().anyMatch( Objects::isNull ) ) {
            throw MappingError.Validation.fields( Map.of( key + ".targetPath", "Provide a target field path with nonnull segments." ) );
        }
        return path;
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record RelToDocumentSourceColumn( long sourceColumnId, String logicalName, String physicalName, int physicalPosition,
                                             PolyType type, String typeDisplay, boolean nullable, boolean primary, Integer precision, Integer scale,
                                             boolean copySupported, Set<PolyType> targetTypeOptions ) {

        public static RelToDocumentSourceColumn from( PhysicalColumn column, boolean primary ) {
            var type = column.getAlgDataType( AlgDataTypeFactory.DEFAULT );
            return new RelToDocumentSourceColumn( column.id, column.logicalName, column.name, column.position, column.type,
                    AlgDataTypeFactory.DEFAULT.createTypeWithNullability( type, true ).getFullTypeString(), column.nullable, primary, column.length, column.scale,
                    column.collectionsType == null && RelToDocumentCopyColumnMappingRule.SUPPORTED_SOURCE_TYPES.contains( column.type ),
                    RelToDocumentConversions.targetTypes( type ) );
        }
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record RelationalSource( long adapterId, String adapterName, long sourceEntityId, long sourceAllocationId,
                                       String logicalTableName, PhysicalSource physicalSource ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record RelToDocumentSourcesResponse( List<RelationalSource> sources ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record RelToDocumentDetail( long mappingId, long adapterId, String adapterName, String mappingName,
                                       long namespaceId, String namespaceName, boolean namespaceCaseSensitive, String logicalCollectionName,
                                       long targetEntityId, long sourceAllocationId, long sourceTableId, String sourceTableName,
                                       DataModel sourceModel, DataModel targetModel, MappingKind kind, List<PhysicalSource> physicalSources,
                                       List<RelToDocumentSourceColumn> sourceColumns, List<RelToDocumentColumn> columns, List<DocumentConstant> constants,
                                       String revision, boolean editable, String readOnlyReason, boolean removable, String removalBlockedReason,
                                       boolean removesTarget, Validation validation, Set<PolyType> targetTypeOptions,
                                       Map<PolyType, TypeParameters> typeParameters, List<RuleOption> availableRules ) {

        public static RelToDocumentDetail from( RelToDocumentMappingState state ) {
            var p = state.physical();
            var catalog = Catalog.getInstance();
            var primary = new SourceTable( p.adapterId, p.namespaceName, p.name ).primaryColumns( catalog, catalog.getSnapshot() );
            var targetTypes = RelToDocumentConvertColumnMappingRule.SUPPORTED_TARGET_TYPES;
            return new RelToDocumentDetail( state.mapping().id(), state.adapter().id, state.adapter().uniqueName, state.mapping().name(),
                    state.namespace().id, state.namespace().name, state.namespace().caseSensitive, state.collection().name,
                    state.collection().id, state.sourceAllocation().id, state.sourceTable().id, state.sourceTable().name,
                    state.mapping().sourceModel(), state.mapping().targetModel(), state.mapping().kind(),
                    List.of( new PhysicalSource( p.allocationId, p.id, p.namespaceName, p.name ) ),
                    state.sourceColumns().stream().sorted( Comparator.comparingInt( column -> column.position ) )
                            .map( column -> RelToDocumentSourceColumn.from( column, primary.contains( column.name ) ) ).toList(),
                    RelToDocumentMappingUpdate.columnsFrom( state.mapping().rules() ).stream().map( RelToDocumentColumn::from ).toList(),
                    RelToDocumentMappingUpdate.constantsFrom( state.mapping().rules() ).stream().map( DocumentConstant::from ).toList(),
                    state.revision(), state.editable(), state.readOnlyReason(), state.removable(), state.removalBlockedReason(), true, Validation.current(),
                    targetTypes, targetTypes.stream().filter( PolyType::allowsPrec ).collect( Collectors.toMap( type -> type, TypeParameters::from ) ),
                    RuleRepository.definitions().stream().filter( definition -> RelToDocumentColumnMappingRule.class.isAssignableFrom( definition.ruleClass() )
                            || definition.ruleClass() == DocumentConstantMappingRule.class ).map( RuleOption::from ).toList() );
        }
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record DocumentSchemaField( List<String> path, List<String> types ) {
    }


    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public record DocumentSchema( List<DocumentSchemaField> fields, int sampledDocuments, boolean truncated ) {
    }

}
