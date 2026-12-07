/*
 * Copyright 2019-2025 The Polypheny Project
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

package org.polypheny.db.processing;

import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.polypheny.db.PolyImplementation;
import org.polypheny.db.adapter.AdapterManager;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.adapter.DataStore;
import org.polypheny.db.adapter.DataStore.NumericAssignment;
import org.polypheny.db.adapter.DataStore.NumericExpression;
import org.polypheny.db.adapter.DataStore.TemporalAssignment;
import org.polypheny.db.adapter.index.Index;
import org.polypheny.db.adapter.index.IndexManager;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.AlgRoot;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.core.common.Modify.Operation;
import org.polypheny.db.algebra.exceptions.ConstraintViolationException;
import org.polypheny.db.algebra.logical.common.LogicalConditionalExecute;
import org.polypheny.db.algebra.logical.relational.LogicalModifyCollect;
import org.polypheny.db.algebra.logical.relational.LogicalRelFilter;
import org.polypheny.db.algebra.logical.relational.LogicalRelModify;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelScan;
import org.polypheny.db.algebra.logical.relational.LogicalRelUnion;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.LogicalDefaultValue;
import org.polypheny.db.catalog.entity.allocation.AllocationPlacement;
import org.polypheny.db.catalog.entity.logical.IdentityColumn;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.logical.LogicalGraph.SubstitutionGraph;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.exceptions.GenericRuntimeException;
import org.polypheny.db.catalog.logistic.ConstraintType;
import org.polypheny.db.catalog.snapshot.LogicalRelSnapshot;
import org.polypheny.db.catalog.snapshot.Snapshot;
import org.polypheny.db.config.RuntimeConfig;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.partition.PartitionManager;
import org.polypheny.db.partition.PartitionManagerFactory;
import org.polypheny.db.partition.properties.PartitionProperty;
import org.polypheny.db.processing.shuttles.QueryParameterizer;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexDynamicParam;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexUtil;
import org.polypheny.db.runtime.PolyphenyDbException;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Statement.GeneratedKeySelection;
import org.polypheny.db.transaction.Statement.InsertReturning;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.PolyTypeUtil;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyFloat;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.util.Pair;
import org.polypheny.db.util.temporal.DateTimeUtils;


/** Resolves identity defaults once, before constraint checking and write routing. */
final class IdentityDmlMaterializer {

    private IdentityDmlMaterializer() {
    }


    static AlgRoot materialize( AlgRoot root, Statement statement, AlgDataType parameterRowType, boolean validateBeforeRouting ) {
        if ( root.alg instanceof LogicalRelModify modify && modify.getEntity() instanceof LogicalTable table ) {
            if ( modify.isInsert() || modify.isUpdate() ) {
                validateIdentityLayout( modify, table, statement );
            }
            if ( modify.isInsert() ) {
                return materializeInsert( root, modify, table, statement, parameterRowType );
            }
            if ( usesMaterializedUpdate( root, statement ) ) {
                return materializeUpdate( root, modify, table, statement, parameterRowType, validateBeforeRouting );
            }
            if ( modify.isDelete() && hasKeyedGraphInput( root, statement ) ) {
                return materializeGraphDelete( root, modify, table, statement, parameterRowType );
            }
        }
        return root;
    }


    private static void validateIdentityLayout( LogicalRelModify modify, LogicalTable table, Statement statement ) {
        Snapshot planned = modify.getCluster().getSnapshot();
        Snapshot locked = statement.getTransaction().getSnapshot();
        if ( planned == locked ) {
            return;
        }
        List<LogicalColumn> plannedColumns = planned.rel().getColumns( table.id );
        List<LogicalColumn> lockedColumns = locked.rel().getColumns( table.id );
        if ( !statement.isInsertRowCaptureRequested()
                && plannedColumns.stream().noneMatch( column -> column.getIdentity() != null )
                && lockedColumns.stream().noneMatch( column -> column.getIdentity() != null ) ) {
            return;
        }

        // RESTART and sequence options may replace the UUID. They are read from the
        // locked snapshot. The row layout, literal defaults and mode belong to the plan.
        AlgDataTypeFactory typeFactory = modify.getCluster().getTypeFactory();
        if ( !columnLayout( plannedColumns, typeFactory ).equals( columnLayout( lockedColumns, typeFactory ) )
                || !planned.rel().getTable( table.id ).map( logicalTable -> logicalTable.primaryKey )
                        .equals( locked.rel().getTable( table.id ).map( logicalTable -> logicalTable.primaryKey ) ) ) {
            throw new GenericRuntimeException( "Identity or column layout of '%s' changed during planning. Retry the statement.", table.name );
        }
    }


    private static List<ColumnLayout> columnLayout( List<LogicalColumn> columns, AlgDataTypeFactory typeFactory ) {
        return columns.stream().sorted( Comparator.comparingInt( column -> column.position ) )
                .map( column -> new ColumnLayout( column.id, column.name, column.getAlgDataType( typeFactory ), column.nullable,
                        column.getLiteralDefaultValue(), column.getIdentity() == null ? null : column.getIdentity().mode() ) )
                .toList();
    }


    private static boolean containsGraphView( AlgNode node ) {
        return node.getEntity() instanceof SubstitutionGraph || node.getInputs().stream().anyMatch( IdentityDmlMaterializer::containsGraphView );
    }


    static boolean hasKeyedGraphInput( AlgRoot root, Statement statement ) {
        return root.alg instanceof LogicalRelModify modify && (modify.isDelete() || modify.isUpdate())
                && modify.getEntity() instanceof LogicalTable table && containsGraphView( modify.getInput() )
                && !rowKey( table, statement.getTransaction().getSnapshot().rel() ).isEmpty();
    }


    static boolean usesMaterializedUpdate( AlgRoot root, Statement statement ) {
        return root.alg instanceof LogicalRelModify modify && modify.isUpdate()
                && (modify.getSourceExpressions().stream().anyMatch( expression -> expression.getKind() == Kind.DEFAULT )
                || hasKeyedGraphInput( root, statement ));
    }


    private static AlgRoot materializeGraphDelete( AlgRoot root, LogicalRelModify modify, LogicalTable table, Statement statement, AlgDataType parameterRowType ) {
        List<List<PolyValue>> matches = readRows( modify.getInput(), statement, parameterRowType );
        statement.getDataContext().resetParameterValues();
        var keys = graphMatchFields( modify, table, statement, parameterRowType, matches );
        Set<List<PolyValue>> selectedKeys = matches.stream().map( row -> primaryKey( row, keys ) ).collect( Collectors.toSet() );
        if ( !ownersMatch( modify, table, statement, parameterRowType, keys, selectedKeys, selectedKeys ) ) {
            throw new GenericRuntimeException( "Cannot identify each selected row in '%s' for deletion.", table.name );
        }
        AlgNode scan = LogicalRelScan.create( modify.getCluster(), table );
        var predicates = selectedKeys.stream().map( values -> keyPredicate( scan, keys, values ) ).toList();
        AlgNode selected = LogicalRelFilter.create( scan, RexUtil.composeDisjunction( modify.getCluster().getRexBuilder(), predicates, false ) );
        statement.setMaterializedDmlRowCount( matches.size() );
        return root.withAlg( LogicalRelModify.create( table, selected, Operation.DELETE, null, null, modify.isFlattened() ) );
    }


    private static List<AlgDataTypeField> graphMatchFields( LogicalRelModify modify, LogicalTable table, Statement statement,
            AlgDataType parameterRowType, List<List<PolyValue>> rows ) {
        var snapshot = statement.getTransaction().getSnapshot();
        List<Long> key = rowKey( table, snapshot.rel() );
        var fields = table.getTupleType().getFields();
        var keyFields = fields.stream().filter( field -> key.contains( field.getId() ) ).toList();
        var owners = rows.stream().map( row -> primaryKey( row, keyFields ) ).collect( Collectors.toSet() );
        // Without enforced uniqueness, two different rows can have the same declared key.
        // A complete tuple can distinguish them on a full placement. On split placements,
        // validateUpdateKeys / ownersMatch must verify the shared key before any write.
        if ( !rows.isEmpty() && snapshot.alloc().getPlacementsFromLogical( table.id ).stream()
                .allMatch( placement -> snapshot.alloc().getColumns( placement.id ).size() == fields.size() )
                && !ownersMatch( modify, table, statement, parameterRowType, keyFields, owners, owners ) ) {
            return fields;
        }
        return keyFields;
    }


    private static AlgRoot materializeInsert( AlgRoot root, LogicalRelModify modify, LogicalTable table, Statement statement, AlgDataType parameterRowType ) {
        AlgNode source = modify.getInput();
        AlgDataType rowType = table.getTupleType();
        List<AlgDataTypeField> targetFields = rowType.getFields();
        List<AlgDataTypeField> sourceFields = source.getTupleType().getFields();
        List<IdentityField> identities = new ArrayList<>();
        int flagIndex = targetFields.size();
        for ( AlgDataTypeField field : targetFields ) {
            if ( flagIndex == sourceFields.size() ) {
                break;
            }
            if ( sourceFields.get( flagIndex ).getName().equals( LogicalRelModify.identityDefaultFieldName( field.getId() ) ) ) {
                LogicalColumn column = statement.getTransaction().getSnapshot().rel().getColumn( field.getId() ).orElseThrow();
                if ( column.getIdentity() == null ) {
                    throw new GenericRuntimeException( "Identity definition changed for column '%s'. Retry the insert.", column.name );
                }
                identities.add( new IdentityField( field.getIndex(), flagIndex++, column.getIdentity(), field.getType().getPolyType() ) );
            }
        }
        // A graph view belongs to the read router. Evaluate its SELECT once before distributing rows to target placements.
        boolean graphSource = containsGraphView( source );
        if ( identities.isEmpty() && !statement.isInsertRowCaptureRequested() && !graphSource ) {
            return root;
        }
        if ( flagIndex != sourceFields.size() ) {
            throw new GenericRuntimeException( "Invalid insert row layout for table '%s'.", table.name );
        }

        Set<Long> nativeTemporalFields = nativeTemporalFields( table, statement );
        List<List<AssignmentInput>> assignmentInputs = new ArrayList<>();
        Optional<List<List<PolyValue>>> nativeRows = Optional.empty();
        if ( !graphSource && identities.isEmpty() && !isScalarInsertSource( source )
                && statement.getQueryProcessor() instanceof AbstractQueryProcessor processor ) {
            nativeRows = processor.readNativeInsertSource( modify, table, parameterRowType, nativeTemporalFields );
        }
        List<List<PolyValue>> sourceRows = nativeRows.orElseGet( () -> readRows( source, statement, parameterRowType, assignmentInputs, table ) );
        for ( IdentityField identity : identities ) {
            int count = (int) sourceRows.stream().filter( row -> row.get( identity.flagIndex() ).asBoolean().value ).count();
            if ( count == 0 ) {
                continue;
            }
            List<Long> values = Catalog.getInstance().getIdentitySequences().reserve( identity.definition(), count );
            int index = 0;
            for ( int rowIndex = 0; rowIndex < sourceRows.size(); rowIndex++ ) {
                List<PolyValue> row = sourceRows.get( rowIndex );
                if ( row.get( identity.flagIndex() ).asBoolean().value ) {
                    row.set( identity.columnIndex(), PolyValue.fromType( values.get( index++ ), identity.type() ) );
                    // The generated value already has the destination type. Discard the source placeholder's assignment.
                    assignmentInputs.get( rowIndex ).set( identity.columnIndex(), null );
                }
            }
        }

        List<AlgDataTypeField> temporalKey = statement.isInsertRowCaptureRequested()
                ? temporalPrimaryKey( table, statement, targetFields ) : List.of();
        Set<Long> changedVarcharFields = convertAssignments( modify, table, statement, targetFields, sourceRows, sourceRows, assignmentInputs,
                nativeRows.isPresent(), temporalKey, nativeTemporalFields );
        ImmutableList.Builder<ImmutableList<RexLiteral>> tuples = ImmutableList.builder();
        List<List<PolyValue>> capturedRows = new ArrayList<>();
        GeneratedKeySelection keySelection = statement.getGeneratedKeySelection();
        boolean generatedOnly = keySelection != null && keySelection.names().isEmpty() && keySelection.indexes().isEmpty();
        for ( List<PolyValue> row : sourceRows ) {
            ImmutableList.Builder<RexLiteral> tuple = ImmutableList.builder();
            for ( AlgDataTypeField field : targetFields ) {
                tuple.add( toLiteral( row.get( field.getIndex() ), field ) );
            }
            ImmutableList<RexLiteral> inserted = tuple.build();
            tuples.add( inserted );
            if ( statement.isInsertRowCaptureRequested() && (!generatedOnly
                    || identities.stream().anyMatch( identity -> row.get( identity.flagIndex() ).asBoolean().value )) ) {
                List<PolyValue> captured = new ArrayList<>( row.subList( 0, targetFields.size() ) );
                for ( AlgDataTypeField field : targetFields ) {
                    int index = field.getIndex();
                    PolyType type = field.getType().getPolyType();
                    if ( PolyType.NUMERIC_TYPES.contains( type ) || isTimeType( type ) ) {
                        captured.set( index, inserted.get( index ).getValue() );
                    }
                }
                capturedRows.add( captured );
            }
        }
        ImmutableList<ImmutableList<RexLiteral>> inserted = tuples.build();
        if ( statement.isInsertRowCaptureRequested() ) {
            List<AlgDataTypeField> validationKey = temporalKey;
            if ( validationKey.isEmpty() && !changedVarcharFields.isEmpty() ) {
                List<AlgDataTypeField> primaryKey = insertPrimaryKey( table, statement, targetFields );
                if ( primaryKey.stream().anyMatch( field -> changedVarcharFields.contains( field.getId() ) ) ) {
                    validationKey = primaryKey;
                }
            }
            validateInsertedKeys( modify, table, statement, parameterRowType, validationKey, inserted );
            captureStoredRows( modify, table, statement, parameterRowType, targetFields, capturedRows );
        }

        // Parameter sets have already been expanded into concrete rows, once each.
        statement.getDataContext().resetParameterValues();
        statement.setMaterializedDmlRowCount( sourceRows.size() );
        AlgNode values = LogicalRelValues.create( modify.getCluster(), rowType, inserted );
        return root.withAlg( modify.copy( modify.getTraitSet(), List.of( values ) ) );
    }


    private static boolean isScalarInsertSource( AlgNode source ) {
        return source instanceof LogicalRelValues
                || source instanceof LogicalRelProject project && project.getInput() instanceof LogicalRelValues values
                && values.getTuples().size() == 1;
    }


    private static Set<Long> nativeTemporalFields( LogicalTable table, Statement statement ) {
        Set<Long> fields = new HashSet<>();
        for ( LogicalColumn column : statement.getTransaction().getSnapshot().rel().getColumns( table.id ) ) {
            if ( isTimeType( column.type ) && column.length == null && column.collectionsType == null ) {
                fields.add( column.id );
            }
        }
        return fields;
    }


    private static Set<Long> convertAssignments( LogicalRelModify modify, LogicalTable table, Statement statement,
            List<AlgDataTypeField> fields, List<List<PolyValue>> rows, List<List<PolyValue>> placementRows, List<List<AssignmentInput>> assignmentInputs,
            boolean nativeNumeric, List<AlgDataTypeField> temporalKey, Set<Long> nativeTemporalFields ) {
        Map<AlgDataTypeField, Map<Integer, NumericAssignment>> numerics = new LinkedHashMap<>();
        Map<AlgDataTypeField, Map<Integer, TemporalAssignment>> times = new LinkedHashMap<>();
        Map<AlgDataTypeField, Map<Integer, PolyValue>> strings = new LinkedHashMap<>();
        for ( AlgDataTypeField field : fields ) {
            PolyType target = field.getType().getPolyType();
            if ( target == PolyType.VARCHAR && modify.isInsert() && field.getType().getPrecision() >= 0 ) {
                Map<Integer, PolyValue> assignments = varcharAssignments( field, rows );
                if ( !assignments.isEmpty() ) {
                    strings.put( field, assignments );
                }
                continue;
            }
            if ( isTimeType( target ) ) {
                Map<Integer, TemporalAssignment> assignments = temporalAssignments( field, rows, assignmentInputs,
                        nativeTemporalFields.contains( field.getId() ) );
                if ( !assignments.isEmpty() ) {
                    times.put( field, assignments );
                }
                continue;
            }
            boolean canonicalDecimal = target == PolyType.DECIMAL && (modify.isUpdate() || temporalKey.contains( field ));
            if ( !PolyType.NUMERIC_TYPES.contains( target ) || (nativeNumeric && !canonicalDecimal) ) {
                continue;
            }
            Map<Integer, NumericAssignment> assignments = new LinkedHashMap<>();
            int index = field.getIndex();
            for ( int i = 0; i < rows.size(); i++ ) {
                List<PolyValue> row = rows.get( i );
                PolyValue value = row.get( index );
                AssignmentInput input = nativeNumeric ? null : assignmentInputs.get( i ).get( index );
                boolean hasNumber = value != null && !value.isNull() && value.isNumber();
                if ( input != null && requiresNativeAssignment( input, field.getType(), hasNumber ) ) {
                    NumericExpression expression = input.expression() == null ? null : new NumericExpression( input.expression(), input.parameters() );
                    assignments.put( i, new NumericAssignment( value, input.type(), expression ) );
                    continue;
                }
                if ( canonicalDecimal && hasNumber && needsDecimalReadback( field, value ) ) {
                    assignments.put( i, new NumericAssignment( value, field.getType(), null ) );
                    continue;
                }
                if ( !hasNumber || target != PolyType.BIGINT || value.isInteger() || value.isLong() ) {
                    continue;
                }
                try {
                    BigDecimal number = value.asNumber().bigDecimalValue();
                    if ( number.stripTrailingZeros().scale() <= 0 ) {
                        row.set( index, PolyLong.of( number.longValueExact() ) );
                    } else {
                        assignments.put( i, new NumericAssignment( value, field.getType(), null ) );
                    }
                } catch ( ArithmeticException | NumberFormatException e ) {
                    throw numericAssignmentOutOfRange( field, value, e );
                }
            }
            if ( !assignments.isEmpty() ) {
                numerics.put( field, assignments );
            }
        }
        if ( numerics.isEmpty() && times.isEmpty() && strings.isEmpty() ) {
            return Set.of();
        }
        PartitionProperty partitions = statement.getTransaction().getSnapshot().alloc().getPartitionProperty( table.id ).orElseThrow();
        AlgDataTypeField partitionField = partitions.isPartitioned
                ? table.getTupleType().getFields().stream().filter( field -> field.getId() == partitions.partitionColumnId ).findFirst().orElseThrow() : null;
        List<AlgDataTypeField> conversionOrder = fields.stream()
                .filter( field -> times.containsKey( field ) || numerics.containsKey( field ) || strings.containsKey( field ) )
                .sorted( Comparator.comparing( field -> !field.equals( partitionField ) ) ).toList();
        Set<Long> changedVarcharFields = new HashSet<>();
        for ( AlgDataTypeField field : conversionOrder ) {
            if ( strings.containsKey( field ) ) {
                Map<Integer, PolyValue> assignments = strings.get( field );
                convertOnPlacement( modify, table, statement, field, partitionField, partitions, rows, placementRows, assignments,
                        (store, values) -> values.stream().<PolyValue>map( value ->
                                store.normalizeVarcharAssignment( value.asString(), field.getType().getPrecision() ) ).toList() );
                if ( assignments.entrySet().stream().anyMatch( entry -> !entry.getValue().equals( rows.get( entry.getKey() ).get( field.getIndex() ) ) ) ) {
                    changedVarcharFields.add( field.getId() );
                }
            } else if ( times.containsKey( field ) ) {
                convertOnPlacement( modify, table, statement, field, partitionField, partitions, rows, placementRows, times.get( field ),
                        (store, values) -> store.castTemporalAssignments( statement.getTransaction(), modify.getCluster(), field.getType(),
                                nativeTemporalFields.contains( field.getId() ), values ) );
            } else {
                convertOnPlacement( modify, table, statement, field, partitionField, partitions, rows, placementRows, numerics.get( field ),
                        (store, values) -> store.castNumericAssignments( statement.getTransaction(), modify.getCluster(), field.getType(), values ) );
            }
        }
        return changedVarcharFields;
    }


    private static Map<Integer, PolyValue> varcharAssignments( AlgDataTypeField field, List<List<PolyValue>> rows ) {
        Map<Integer, PolyValue> assignments = new LinkedHashMap<>();
        int precision = field.getType().getPrecision();
        for ( int i = 0; i < rows.size(); i++ ) {
            PolyValue value = rows.get( i ).get( field.getIndex() );
            if ( value != null && !value.isNull() && value.isString() && value.asString().value.length() > precision ) {
                assignments.put( i, value );
            }
        }
        return assignments;
    }


    private static boolean isTimeType( PolyType type ) {
        return type == PolyType.TIME || type == PolyType.TIMESTAMP;
    }


    private static int millisPerTimeUnit( int precision ) {
        return switch ( precision ) {
            case 0 -> 1000;
            case 1 -> 100;
            case 2 -> 10;
            default -> 1;
        };
    }


    private static Map<Integer, TemporalAssignment> temporalAssignments( AlgDataTypeField field, List<List<PolyValue>> rows,
            List<List<AssignmentInput>> assignmentInputs, boolean nativePrecision ) {
        int millisPerUnit = nativePrecision ? 1000 : millisPerTimeUnit( field.getType().getPrecision() );
        Map<Integer, TemporalAssignment> assignments = new LinkedHashMap<>();
        for ( int i = 0; i < rows.size(); i++ ) {
            PolyValue value = rows.get( i ).get( field.getIndex() );
            if ( value != null && !value.isNull() ) {
                PolyValue temporal = toLiteral( value, field ).getValue();
                AssignmentInput input = assignmentInputs.isEmpty() ? null : assignmentInputs.get( i ).get( field.getIndex() );
                if ( input != null && isTimeType( input.type().getPolyType() ) ) {
                    assignments.put( i, new TemporalAssignment( temporal, input.expression(), input.parameters() ) );
                } else if ( temporal.asTemporal().getMillisSinceEpoch() % millisPerUnit != 0
                        || (temporal.isTime() && temporal.asTime().getOfDay() == DateTimeUtils.MILLIS_PER_DAY) ) {
                    assignments.put( i, new TemporalAssignment( temporal, null, Map.of() ) );
                }
            }
        }
        return assignments;
    }


    private static boolean requiresNativeAssignment( AssignmentInput input, AlgDataType target, boolean hasNumber ) {
        RexNode expression = input.expression();
        if ( expression instanceof RexCall ) {
            return true;
        }
        if ( !hasNumber ) {
            return false;
        }
        if ( target.getPolyType() == PolyType.DECIMAL ) {
            // The destination still performs the final assignment. Only explicitly typed
            // source parameters need their own DECIMAL constraint applied first.
            return expression instanceof RexDynamicParam
                    && (input.type().getPolyType() != PolyType.DECIMAL || input.type().getPrecision() != target.getPrecision()
                    || input.type().getScale() != target.getScale());
        }
        return input.type().getPolyType() != target.getPolyType();
    }


    private static <T> void convertOnPlacement( LogicalRelModify modify, LogicalTable table, Statement statement,
            AlgDataTypeField field, AlgDataTypeField partitionField, PartitionProperty partitions,
            List<List<PolyValue>> rows, List<List<PolyValue>> placementRows, Map<Integer, T> assignments, BiFunction<DataStore<?>, List<T>, List<PolyValue>> convert ) {
        String assignmentKind = switch ( field.getType().getPolyType() ) {
            case TIME, TIMESTAMP -> "temporal";
            case VARCHAR -> "character";
            default -> "numeric";
        };
        Snapshot snapshot = statement.getTransaction().getSnapshot();
        PartitionManager partitionManager = partitions.isPartitioned
                ? PartitionManagerFactory.getInstance().getPartitionManager( partitions.partitionType ) : null;
        boolean assigningPartition = modify.isInsert() && field.equals( partitionField );
        boolean boundPartitionKey = assigningPartition && modify.getInput() instanceof LogicalRelProject project
                && project.getProjects().get( field.getIndex() ) instanceof RexDynamicParam;
        List<AllocationPlacement> tablePlacements = snapshot.alloc().getPlacementsFromLogical( table.id );
        Map<Long, List<AllocationPlacement>> placements = new LinkedHashMap<>();
        for ( AllocationPlacement placement : tablePlacements ) {
            if ( snapshot.alloc().getColumn( placement.id, field.getId() ).isPresent() ) {
                placements.computeIfAbsent( placement.adapterId, id -> new ArrayList<>() ).add( placement );
            }
        }
        Map<Integer, PolyValue> converted = new HashMap<>();
        for ( Map.Entry<Long, List<AllocationPlacement>> store : placements.entrySet() ) {
            List<Integer> candidates = assignments.keySet().stream().filter( row -> {
                if ( partitionField == null ) {
                    return true;
                }
                // An UPDATE assigns values on the placement of the existing row.
                PolyValue input = placementRows.get( row ).get( partitionField.getIndex() );
                PolyValue key = assigningPartition ? input : toLiteral( input, partitionField ).getValue();
                long partition = targetPartition( table, partitions, partitionManager, key, boundPartitionKey );
                return hasPartition( snapshot, store.getValue(), partition );
            } ).toList();
            if ( candidates.isEmpty() ) {
                continue;
            }
            List<PolyValue> assigned;
            try {
                assigned = convert.apply( AdapterManager.getInstance().getStore( store.getKey() ).orElseThrow(),
                        candidates.stream().map( assignments::get ).toList() );
            } catch ( ArithmeticException e ) {
                throw new PolyphenyDbException( "A " + assignmentKind + " assignment is out of range for column '" + field.getName() + "'.", e, "22003" );
            }
            for ( int i = 0; i < candidates.size(); i++ ) {
                PolyValue value = assigned.get( i );
                PolyValue previous = converted.putIfAbsent( candidates.get( i ), value );
                if ( previous != null && !previous.equals( value ) ) {
                    throw new PolyphenyDbException( "Store placements disagree on the " + assignmentKind + " assignment to column '" + field.getName() + "'.", null, "22000" );
                }
            }
        }
        if ( converted.size() != assignments.size() ) {
            throw new PolyphenyDbException( "Could not identify a store for the " + assignmentKind + " assignment to column '" + field.getName() + "'.", null, "22000" );
        }
        if ( assigningPartition ) {
            for ( Map.Entry<Integer, PolyValue> assignment : converted.entrySet() ) {
                PolyValue input = rows.get( assignment.getKey() ).get( field.getIndex() );
                long original = targetPartition( table, partitions, partitionManager, input, boundPartitionKey );
                long canonical = targetPartition( table, partitions, partitionManager, assignment.getValue(), false );
                if ( original != canonical && !partitionAdapters( snapshot, tablePlacements, original )
                        .equals( partitionAdapters( snapshot, tablePlacements, canonical ) ) ) {
                    throw new PolyphenyDbException( "The " + assignmentKind + " assignment to partition column '" + field.getName()
                            + "' would move the row to a different set of stores.", null, "22000" );
                }
            }
        }
        converted.forEach( ( row, value ) -> rows.get( row ).set( field.getIndex(), value ) );
    }


    private static long targetPartition( LogicalTable table, PartitionProperty partitions, PartitionManager manager, PolyValue key, boolean isBinding ) {
        String value = key == null ? PartitionManager.NULL_STRING : isBinding ? key.toString() : key.toJson().replace( "'", "" );
        return manager.getTargetPartitionId( table, partitions, value );
    }


    private static Set<Long> partitionAdapters( Snapshot snapshot, List<AllocationPlacement> placements, long partition ) {
        Set<Long> adapters = new HashSet<>();
        for ( AllocationPlacement placement : placements ) {
            if ( snapshot.alloc().getAlloc( placement.id, partition ).isPresent() ) {
                adapters.add( placement.adapterId );
            }
        }
        return adapters;
    }


    private static boolean hasPartition( Snapshot snapshot, List<AllocationPlacement> placements, long partition ) {
        return placements.stream().anyMatch( placement -> snapshot.alloc().getAlloc( placement.id, partition ).isPresent() );
    }


    private static List<AlgDataTypeField> insertPrimaryKey( LogicalTable table, Statement statement, List<AlgDataTypeField> fields ) {
        if ( table.primaryKey == null ) {
            return List.of();
        }
        List<Long> key = statement.getTransaction().getSnapshot().rel().getPrimaryKey( table.primaryKey ).orElseThrow().fieldIds;
        return fields.stream().filter( field -> key.contains( field.getId() ) ).toList();
    }


    static List<Long> rowKey( LogicalTable table, LogicalRelSnapshot snapshot ) {
        if ( table.primaryKey != null ) {
            return snapshot.getPrimaryKey( table.primaryKey ).orElseThrow().fieldIds;
        }
        // A nullable UNIQUE tuple cannot identify every row. Prefer a stable catalog key.
        return Stream.concat( snapshot.getConstraints( table.id ).stream().filter( c -> c.type == ConstraintType.UNIQUE ).map( c -> c.key ),
                        snapshot.getIndexes( table.id, true ).stream().map( index -> index.key ) )
                .filter( key -> key.fieldIds.stream().noneMatch( id -> snapshot.getColumn( id ).orElseThrow().nullable ) )
                .min( Comparator.naturalOrder() ).map( key -> key.fieldIds ).orElseGet( ImmutableList::of );
    }


    private static List<AlgDataTypeField> temporalPrimaryKey( LogicalTable table, Statement statement, List<AlgDataTypeField> fields ) {
        if ( fields.stream().noneMatch( field -> isTimeType( field.getType().getPolyType() ) ) ) {
            return List.of();
        }
        List<AlgDataTypeField> key = insertPrimaryKey( table, statement, fields );
        return key.stream().anyMatch( field -> isTimeType( field.getType().getPolyType() ) ) ? key : List.of();
    }


    private static void validateInsertedKeys( LogicalRelModify modify, LogicalTable table, Statement statement, AlgDataType parameterRowType,
            List<AlgDataTypeField> key, List<ImmutableList<RexLiteral>> inserted ) {
        if ( key.isEmpty() || inserted.isEmpty() ) {
            return;
        }
        List<List<PolyValue>> rows = inserted.stream().map( tuple -> tuple.stream().map( RexLiteral::getValue ).toList() ).toList();
        Set<List<PolyValue>> keys = new HashSet<>();
        for ( List<PolyValue> row : rows ) {
            if ( !keys.add( primaryKey( row, key ) ) ) {
                throw new PolyphenyDbException( "Multiple rows in the INSERT assign the same primary key in '%s'.".formatted( table.name ), null, "23505" );
            }
        }
        prepareStoredValueReadback( modify, table, statement, parameterRowType, key, List.of(), rows, true );
    }


    private static void captureStoredRows( LogicalRelModify modify, LogicalTable table, Statement statement,
            AlgDataType parameterRowType, List<AlgDataTypeField> fields, List<List<PolyValue>> rows ) {
        InsertReturning projection = statement.getInsertReturning() != null ? statement.getInsertReturning() : statement.getGeneratedKeysProjection();
        List<AlgDataTypeField> projectedFields = projection.ordinals().stream().distinct().map( fields::get )
                .filter( field -> rows.stream().anyMatch( row -> needsStoredValueReadback( field, row.get( field.getIndex() ) ) ) )
                .toList();
        if ( projectedFields.isEmpty() ) {
            statement.setInsertedRows( rows );
            return;
        }
        List<List<PolyValue>> affectedRows = rows.stream().filter( row -> projectedFields.stream()
                .anyMatch( field -> needsStoredValueReadback( field, row.get( field.getIndex() ) ) ) ).toList();
        List<Long> key = rowKey( table, statement.getTransaction().getSnapshot().rel() );
        if ( key.isEmpty() ) {
            throw new GenericRuntimeException( "Reading back stored values in '%s' requires a primary key or a non-null unique key.", table.name );
        }
        List<AlgDataTypeField> keyFields = fields.stream().filter( field -> key.contains( field.getId() ) ).toList();
        List<StoredValueBatch> batches = prepareStoredValueReadback( modify, table, statement, parameterRowType, keyFields, projectedFields, affectedRows, false );
        statement.setInsertedRowsReader( () -> readStoredValues( table, statement, parameterRowType, projectedFields, rows, batches ) );
    }


    private static boolean needsStoredValueReadback( AlgDataTypeField field, PolyValue value ) {
        return needsDecimalReadback( field, value ) || exceedsVarcharLength( field, value );
    }


    private static boolean exceedsVarcharLength( AlgDataTypeField field, PolyValue value ) {
        AlgDataType type = field.getType();
        if ( type.getPolyType() != PolyType.VARCHAR || type.getPrecision() < 0
                || value == null || value.isNull() || !value.isString() ) {
            return false;
        }
        String text = value.asString().value;
        return text.codePointCount( 0, text.length() ) > type.getPrecision();
    }


    private static boolean needsDecimalReadback( AlgDataTypeField field, PolyValue value ) {
        if ( value == null || value.isNull() ) {
            return false;
        }
        AlgDataType type = field.getType();
        return type.getPolyType() == PolyType.DECIMAL && PolyTypeUtil.hasScale( type ) && value.asNumber().bigDecimalValue().scale() != type.getScale();
    }


    // Read coerced values in the same transaction after INSERT, projecting the input ordinal
    // so the output follows the original statement's row order.
    private static List<StoredValueBatch> prepareStoredValueReadback( LogicalRelModify modify, LogicalTable table, Statement statement,
            AlgDataType parameterRowType, List<AlgDataTypeField> keyFields, List<AlgDataTypeField> projectedFields, List<List<PolyValue>> rows,
            boolean requireNewKeys ) {
        RexBuilder rex = modify.getCluster().getRexBuilder();
        List<StoredValueBatch> batches = new ArrayList<>();
        int batchSize = 128;
        for ( int offset = 0; offset < rows.size(); offset += batchSize ) {
            List<List<PolyValue>> batch = rows.subList( offset, Math.min( offset + batchSize, rows.size() ) );
            LogicalRelScan scan = LogicalRelScan.create( modify.getCluster(), table );
            List<RexNode> predicates = new ArrayList<>();
            List<RexNode> matches = new ArrayList<>();
            for ( int index = 0; index < batch.size(); index++ ) {
                List<PolyValue> row = batch.get( index );
                List<RexNode> keyMatch = keyFields.stream().map( field -> rex.makeCall( OperatorRegistry.get( OperatorName.EQUALS ),
                        rex.makeInputRef( scan, field.getIndex() ), storedKeyLiteral( rex, field, row.get( field.getIndex() ) ) ) ).toList();
                RexNode predicate = RexUtil.composeConjunction( rex, keyMatch, false );
                predicates.add( predicate );
                matches.add( predicate );
                matches.add( rex.makeExactLiteral( BigDecimal.valueOf( index ) ) );
            }
            matches.add( rex.makeExactLiteral( BigDecimal.valueOf( -1 ) ) );
            List<RexNode> expressions = new ArrayList<>();
            expressions.add( rex.makeCall( OperatorRegistry.get( OperatorName.CASE ), matches ) );
            projectedFields.forEach( field -> expressions.add( rex.makeInputRef( scan, field.getIndex() ) ) );
            List<String> aliases = new ArrayList<>();
            aliases.add( "insert_ordinal" );
            projectedFields.forEach( field -> aliases.add( field.getName() ) );
            AlgNode filtered = LogicalRelFilter.create( scan, RexUtil.composeDisjunction( rex, predicates, false ) );
            AlgNode projected = LogicalRelProject.create( filtered, expressions, aliases );
            boolean castsKey = batch.stream().anyMatch( row -> keyFields.stream().anyMatch( field -> {
                PolyValue value = row.get( field.getIndex() );
                return needsDecimalKeyCoercion( field, value ) || exceedsVarcharLength( field, value );
            } ) );
            // A dialect or optimizer must not turn a lookup cast into a different, already-existing key.
            // Detect preexisting matches and refuse to expose them as rows written by this INSERT.
            Set<Integer> existing = new HashSet<>();
            if ( requireNewKeys || castsKey ) {
                readStoredValueBatch( projected, statement, parameterRowType )
                        .forEach( stored -> existing.add( stored.get( 0 ).asNumber().intValue() ) );
            }
            if ( requireNewKeys && !existing.isEmpty() ) {
                throw new PolyphenyDbException( "Cannot project stored values for an INSERT whose primary key already exists in '%s'."
                        .formatted( table.name ), null, "23505" );
            }
            batches.add( new StoredValueBatch( batch, projected, existing ) );
        }
        return batches;
    }


    private static List<List<PolyValue>> readStoredValues( LogicalTable table, Statement statement, AlgDataType parameterRowType,
            List<AlgDataTypeField> projectedFields, List<List<PolyValue>> rows, List<StoredValueBatch> batches ) {
        for ( StoredValueBatch batch : batches ) {
            Set<Integer> matched = new HashSet<>();
            for ( List<PolyValue> stored : readStoredValueBatch( batch.query(), statement, parameterRowType ) ) {
                int index = stored.get( 0 ).asNumber().intValue();
                if ( index < 0 || index >= batch.rows().size() || batch.existing().contains( index ) || !matched.add( index ) ) {
                    throw new GenericRuntimeException( "Could not match an inserted row in '%s' to its stored values.", table.name );
                }
                List<PolyValue> row = batch.rows().get( index );
                for ( int column = 0; column < projectedFields.size(); column++ ) {
                    AlgDataTypeField field = projectedFields.get( column );
                    int fieldIndex = field.getIndex();
                    if ( needsStoredValueReadback( field, row.get( fieldIndex ) ) ) {
                        row.set( fieldIndex, stored.get( column + 1 ) );
                    }
                }
            }
            if ( matched.size() != batch.rows().size() ) {
                throw new GenericRuntimeException( "Could not read back all inserted rows in '%s'.", table.name );
            }
        }
        return rows;
    }


    private static List<List<PolyValue>> readStoredValueBatch( AlgNode projected, Statement statement, AlgDataType parameterRowType ) {
        DataContext context = statement.getDataContext();
        List<Map<Long, PolyValue>> originalValues = context.getParameterValues();
        Map<Long, AlgDataType> originalTypes = Map.copyOf( context.getParameterTypes() );
        context.resetParameterValues();
        try {
            List<List<PolyValue>> stored = new ArrayList<>();
        readRows( projected, statement, parameterRowType, Map.of(), stored, null, null );
            return stored;
        } finally {
            context.setParameterTypes( originalTypes );
            context.setParameterValues( originalValues );
        }
    }


    private static boolean needsDecimalKeyCoercion( AlgDataTypeField field, PolyValue value ) {
        return needsDecimalReadback( field, value )
                && value.asNumber().bigDecimalValue().stripTrailingZeros().scale() > field.getType().getScale();
    }


    private static RexNode storedKeyLiteral( RexBuilder rex, AlgDataTypeField field, PolyValue value ) {
        if ( needsDecimalKeyCoercion( field, value ) ) {
            // Let the store apply its own precision and scale conversion to a decimal primary key.
            return rex.makeAbstractCast( field.getType(), rex.makeExactLiteral( value.asNumber().bigDecimalValue() ) );
        }
        if ( exceedsVarcharLength( field, value ) ) {
            // Match the stored key when the store accepts excess trailing spaces on assignment.
            return rex.makeAbstractCast( field.getType(), rex.makeLiteral( value.asString().value ) );
        }
        return toLiteral( value, field );
    }


    private record StoredValueBatch( List<List<PolyValue>> rows, AlgNode query, Set<Integer> existing ) {
    }


    private static AlgRoot materializeUpdate( AlgRoot root, LogicalRelModify modify, LogicalTable table,
            Statement statement, AlgDataType parameterRowType, boolean validateBeforeRouting ) {
        Snapshot snapshot = statement.getTransaction().getSnapshot();
        AlgDataType rowType = table.getTupleType();
        List<AlgDataTypeField> targetFields = rowType.getFields();
        List<AlgDataTypeField> updateFields = modify.getUpdateColumns().stream().map( name -> rowType.getField( name, true, false ) ).toList();
        List<List<AssignmentInput>> sourceInputs = new ArrayList<>();
        List<List<PolyValue>> sourceRows = readRows( modify.getInput(), statement, parameterRowType, sourceInputs, null );
        statement.getDataContext().resetParameterValues();

        List<Long> rowKey = containsGraphView( modify.getInput() )
                ? graphMatchFields( modify, table, statement, parameterRowType, sourceRows ).stream().map( AlgDataTypeField::getId ).toList()
                : rowKey( table, snapshot.rel() );
        if ( rowKey.isEmpty() && !sourceRows.isEmpty() ) {
            throw new GenericRuntimeException( "Identity update on '%s' requires a primary key or a non-null unique key.", table.name );
        }
        List<List<Long>> generated = new ArrayList<>();
        for ( int i = 0; i < updateFields.size(); i++ ) {
            if ( modify.getSourceExpressions().get( i ).getKind() != Kind.DEFAULT ) {
                generated.add( List.of() );
                continue;
            }
            LogicalColumn column = snapshot.rel().getColumn( updateFields.get( i ).getId() ).orElseThrow();
            if ( column.getIdentity() == null ) {
                throw new GenericRuntimeException( "Identity definition changed for column '%s'. Retry the update.", column.name );
            }
            generated.add( sourceRows.isEmpty() ? List.of() : Catalog.getInstance().getIdentitySequences().reserve( column.getIdentity(), sourceRows.size() ) );
        }

        Set<Long> predicates = new LinkedHashSet<>( rowKey );
        PartitionProperty partition = snapshot.alloc().getPartitionProperty( table.id ).orElseThrow();
        if ( partition.isPartitioned && updateFields.stream().anyMatch( field -> field.getId() == partition.partitionColumnId ) ) {
            predicates.add( partition.partitionColumnId );
        }
        List<AlgDataTypeField> predicateFields = targetFields.stream().filter( field -> predicates.contains( field.getId() ) ).toList();

        List<List<PolyValue>> replacementRows = new ArrayList<>();
        List<List<AssignmentInput>> assignmentInputs = new ArrayList<>();
        for ( int i = 0; i < sourceRows.size(); i++ ) {
            List<PolyValue> source = sourceRows.get( i );
            List<PolyValue> replacement = new ArrayList<>( source.subList( 0, targetFields.size() ) );
            List<AssignmentInput> inputs = new ArrayList<>( Collections.nCopies( targetFields.size(), null ) );
            for ( int j = 0; j < updateFields.size(); j++ ) {
                AlgDataTypeField field = updateFields.get( j );
                if ( generated.get( j ).isEmpty() ) {
                    int sourceIndex = targetFields.size() + j;
                    replacement.set( field.getIndex(), source.get( sourceIndex ) );
                    inputs.set( field.getIndex(), sourceInputs.get( i ).get( sourceIndex ) );
                } else {
                    replacement.set( field.getIndex(), PolyValue.fromType( generated.get( j ).get( i ), field.getType().getPolyType() ) );
                }
            }
            replacementRows.add( replacement );
            assignmentInputs.add( inputs );
        }
        // Use the stored assignment values for the writes, constraint checks, and indexes.
        convertAssignments( modify, table, statement, updateFields, replacementRows, sourceRows, assignmentInputs,
                false, List.of(), nativeTemporalFields( table, statement ) );

        List<AlgNode> updates = new ArrayList<>();
        for ( int i = 0; i < replacementRows.size(); i++ ) {
            List<PolyValue> replacement = replacementRows.get( i );
            List<RexNode> assignments = new ArrayList<>();
            for ( AlgDataTypeField field : updateFields ) {
                PolyValue value = replacement.get( field.getIndex() );
                RexLiteral literal = toLiteral( value, field );
                assignments.add( literal );
                replacement.set( field.getIndex(), literal.getValue() );
            }
            updates.add( updateOneRow( modify, table, targetFields, predicateFields, sourceRows.get( i ), assignments ) );
        }

        if ( updates.isEmpty() ) {
            RexBuilder rex = modify.getCluster().getRexBuilder();
            List<RexNode> noOpAssignments = new ArrayList<>();
            for ( AlgDataTypeField field : updateFields ) {
                noOpAssignments.add( rex.makeNullLiteral( field.getType() ) );
            }
            updates.add( updateOneRow( modify, table, targetFields, predicateFields, List.of(), noOpAssignments ) );
        } else {
            List<AlgDataTypeField> keyFields = targetFields.stream().filter( field -> rowKey.contains( field.getId() ) ).toList();
            validateUpdateKeys( modify, table, statement, parameterRowType, keyFields, sourceRows, replacementRows );
            if ( validateBeforeRouting ) {
                validateBeforeRouting( root, modify, statement, parameterRowType, targetFields, updateFields, sourceRows, replacementRows );
            }
            if ( RuntimeConfig.POLYSTORE_INDEXES_ENABLED.getBoolean() ) {
                updateIndexes( table, statement, targetFields, sourceRows, replacementRows );
            }
        }
        statement.setMaterializedDmlRowCount( sourceRows.size() );
        return root.withAlg( updates.size() == 1 ? updates.get( 0 ) : LogicalModifyCollect.create( updates, true ) );
    }


    /** Runs the strategy's prechecks for the whole input while the old values are still visible. */
    private static void validateBeforeRouting(
            AlgRoot root, LogicalRelModify modify, Statement statement, AlgDataType parameterRowType,
            List<AlgDataTypeField> targetFields, List<AlgDataTypeField> updateFields,
            List<List<PolyValue>> sourceRows, List<List<PolyValue>> replacementRows ) {
        AlgDataTypeFactory.Builder inputType = modify.getCluster().getTypeFactory().builder();
        targetFields.forEach( inputType::add );
        List<String> sourceNames = modify.getInput().getTupleType().getFieldNames();
        for ( int i = 0; i < updateFields.size(); i++ ) {
            inputType.add( null, sourceNames.get( targetFields.size() + i ), null, updateFields.get( i ).getType() );
        }
        ImmutableList.Builder<ImmutableList<RexLiteral>> tuples = ImmutableList.builder();
        for ( int i = 0; i < sourceRows.size(); i++ ) {
            ImmutableList.Builder<RexLiteral> tuple = ImmutableList.builder();
            List<PolyValue> previous = sourceRows.get( i );
            List<PolyValue> replacement = replacementRows.get( i );
            targetFields.forEach( field -> tuple.add( toLiteral( previous.get( field.getIndex() ), field ) ) );
            updateFields.forEach( field -> tuple.add( toLiteral( replacement.get( field.getIndex() ), field ) ) );
            tuples.add( tuple.build() );
        }
        AlgNode input = LogicalRelValues.create( modify.getCluster(), inputType.build(), tuples.build() );
        RexBuilder rex = modify.getCluster().getRexBuilder();
        List<RexNode> assignments = new ArrayList<>();
        for ( int i = 0; i < updateFields.size(); i++ ) {
            assignments.add( rex.makeInputRef( input, targetFields.size() + i ) );
        }
        LogicalRelModify validation = LogicalRelModify.create( modify.getEntity(), input, Operation.UPDATE,
                modify.getUpdateColumns(), assignments, modify.isFlattened() );
        AlgNode checks = ConstraintEnforceAttacher.enforceConstraintBeforeQuery( root.withAlg( validation ), statement ).alg;
        while ( checks instanceof LogicalConditionalExecute check ) {
            if ( !readRows( check.getLeft(), statement, parameterRowType ).isEmpty() ) {
                throw new ConstraintViolationException( check.getExceptionMessage(), ConstraintViolationException.sqlStateFor( check.getExceptionClass() ) );
            }
            checks = check.getRight();
        }
    }


    private static void validateUpdateKeys(
            LogicalRelModify modify, LogicalTable table, Statement statement, AlgDataType parameterRowType,
            List<AlgDataTypeField> keyFields, List<List<PolyValue>> oldRows, List<List<PolyValue>> newRows ) {
        List<List<PolyValue>> oldKeys = oldRows.stream().map( row -> primaryKey( row, keyFields ) ).toList();
        Set<List<PolyValue>> oldOwners = new HashSet<>( oldKeys );
        if ( oldOwners.size() != oldKeys.size() ) {
            throw new GenericRuntimeException( "Identity update on '%s' requires a unique key for every matching row.", table.name );
        }

        Set<List<PolyValue>> newKeys = new HashSet<>();
        for ( int i = 0; i < newRows.size(); i++ ) {
            List<PolyValue> newKey = primaryKey( newRows.get( i ), keyFields );
            if ( !newKeys.add( newKey ) || (!newKey.equals( oldKeys.get( i ) ) && oldOwners.contains( newKey )) ) {
                throw new GenericRuntimeException( "Identity update on '%s' would reuse another row's key.", table.name );
            }
        }

        Set<List<PolyValue>> candidates = new LinkedHashSet<>( oldKeys );
        candidates.addAll( newKeys );
        if ( !ownersMatch( modify, table, statement, parameterRowType, keyFields, oldOwners, candidates ) ) {
            throw new GenericRuntimeException( "Modification of '%s' could not identify each original row by its key.", table.name );
        }
    }


    private static RexNode keyPredicate( AlgNode scan, List<AlgDataTypeField> fields, List<PolyValue> values ) {
        RexBuilder rex = scan.getCluster().getRexBuilder();
        List<RexNode> parts = new ArrayList<>();
        for ( int i = 0; i < fields.size(); i++ ) {
            AlgDataTypeField field = fields.get( i );
            var ref = rex.makeInputRef( scan, field.getIndex() );
            var value = toLiteral( values.get( i ), field );
            parts.add( value.getValue() == null ? rex.makeCall( OperatorRegistry.get( OperatorName.IS_NULL ), ref )
                    : rex.makeCall( OperatorRegistry.get( OperatorName.EQUALS ), ref, value ) );
        }
        return RexUtil.composeConjunction( rex, parts, false );
    }


    // A store can contain duplicate declared keys when unique constraint enforcement was disabled.
    private static boolean ownersMatch( LogicalRelModify modify, LogicalTable table, Statement statement, AlgDataType parameterRowType,
            List<AlgDataTypeField> keyFields, Set<List<PolyValue>> oldOwners, Set<List<PolyValue>> candidates ) {
        RexBuilder rex = modify.getCluster().getRexBuilder();
        AlgNode scan = LogicalRelScan.create( modify.getCluster(), table );
        List<RexNode> keyRefs = keyFields.stream().<RexNode>map( field -> rex.makeInputRef( scan, field.getIndex() ) ).toList();
        List<String> keyNames = keyFields.stream().map( AlgDataTypeField::getName ).toList();
        List<List<PolyValue>> checks = new ArrayList<>( candidates );
        Set<List<PolyValue>> seen = new HashSet<>();
        int batchSize = 128;
        for ( int offset = 0; offset < checks.size(); offset += batchSize ) {
            List<RexNode> alternatives = checks.subList( offset, Math.min( offset + batchSize, checks.size() ) ).stream()
                    .map( key -> keyPredicate( scan, keyFields, key ) ).toList();
            AlgNode filtered = LogicalRelFilter.create( scan, RexUtil.composeDisjunction( rex, alternatives, false ) );
            AlgNode projected = LogicalRelProject.create( filtered, keyRefs, keyNames );
            for ( List<PolyValue> row : readRows( projected, statement, parameterRowType ) ) {
                List<PolyValue> key = new ArrayList<>();
                for ( int i = 0; i < keyFields.size(); i++ ) {
                    key.add( toLiteral( row.get( i ), keyFields.get( i ) ).getValue() );
                }
                if ( !oldOwners.contains( key ) || !seen.add( key ) ) {
                    return false;
                }
            }
        }
        return seen.equals( oldOwners );
    }


    private static List<PolyValue> primaryKey( List<PolyValue> row, List<AlgDataTypeField> keyFields ) {
        return keyFields.stream().map( field -> toLiteral( row.get( field.getIndex() ), field ).getValue() ).toList();
    }


    private static LogicalRelModify updateOneRow(
            LogicalRelModify modify, LogicalTable table, List<AlgDataTypeField> fields, List<AlgDataTypeField> keys,
            List<PolyValue> oldValues, List<? extends RexNode> assignments ) {
        RexBuilder rex = modify.getCluster().getRexBuilder();
        AlgNode scan = LogicalRelScan.create( modify.getCluster(), table );
        List<RexNode> conditions = new ArrayList<>();
        for ( AlgDataTypeField field : keys ) {
            if ( oldValues.isEmpty() ) {
                break;
            }
            RexNode ref = rex.makeInputRef( scan, field.getIndex() );
            RexLiteral prior = toLiteral( oldValues.get( field.getIndex() ), field );
            conditions.add( prior.getValue() == null
                    ? rex.makeCall( OperatorRegistry.get( OperatorName.IS_NULL ), ref )
                    : rex.makeCall( OperatorRegistry.get( OperatorName.EQUALS ), ref, prior ) );
        }
        RexNode condition = oldValues.isEmpty() ? rex.makeLiteral( false ) : RexUtil.composeConjunction( rex, conditions, false );
        AlgNode filtered = LogicalRelFilter.create( scan, condition );
        List<RexNode> projections = new ArrayList<>();
        for ( AlgDataTypeField field : fields ) {
            projections.add( rex.makeInputRef( filtered, field.getIndex() ) );
        }
        projections.addAll( assignments );
        AlgNode input = LogicalRelProject.create( filtered, projections, modify.getInput().getTupleType().getFieldNames() );
        return LogicalRelModify.create( table, input, Operation.UPDATE, modify.getUpdateColumns(), assignments, modify.isFlattened() );
    }


    private static void updateIndexes(
            LogicalTable table, Statement statement, List<AlgDataTypeField> fields, List<List<PolyValue>> oldRows, List<List<PolyValue>> newRows ) {
        var namespace = statement.getTransaction().getSnapshot().getNamespace( table.namespaceId ).orElseThrow();
        for ( Index index : IndexManager.getInstance().getIndices( namespace, table ) ) {
            List<Integer> indexed = index.getColumns().stream().map( name -> fieldIndex( fields, name ) ).toList();
            List<Integer> targets = index.getTargetColumns().stream().map( name -> fieldIndex( fields, name ) ).toList();
            List<Pair<List<PolyValue>, List<PolyValue>>> deleted = new ArrayList<>();
            List<Pair<List<PolyValue>, List<PolyValue>>> inserted = new ArrayList<>();
            for ( int i = 0; i < oldRows.size(); i++ ) {
                List<PolyValue> oldRow = oldRows.get( i );
                List<PolyValue> newRow = newRows.get( i );
                Pair<List<PolyValue>, List<PolyValue>> oldEntry = new Pair<>( indexed.stream().map( oldRow::get ).toList(), targets.stream().map( oldRow::get ).toList() );
                Pair<List<PolyValue>, List<PolyValue>> newEntry = new Pair<>( indexed.stream().map( newRow::get ).toList(), targets.stream().map( newRow::get ).toList() );
                if ( !oldEntry.equals( newEntry ) ) {
                    deleted.add( oldEntry );
                    inserted.add( newEntry );
                }
            }
            index.deleteAllPrimary( statement.getTransaction().getXid(), deleted );
            index.insertAll( statement.getTransaction().getXid(), inserted );
        }
    }


    private static int fieldIndex( List<AlgDataTypeField> fields, String name ) {
        return fields.stream().filter( field -> field.getName().equals( name ) ).findFirst().orElseThrow().getIndex();
    }


    private static RexLiteral toLiteral( PolyValue value, AlgDataTypeField field ) {
        AlgDataType type = field.getType();
        if ( value == null || value.isNull() ) {
            if ( !type.isNullable() ) {
                throw new GenericRuntimeException( "Column '%s' does not allow NULL.", field.getName() );
            }
            return new RexLiteral( null, type, type.getPolyType(), true );
        }
        if ( type.getPolyType() == PolyType.DECIMAL ) {
            return new RexLiteral( PolyBigDecimal.convert( value ), type, PolyType.DECIMAL, true );
        }
        if ( value.isNumber() && (type.getPolyType() == PolyType.REAL || type.getPolyType() == PolyType.FLOAT) ) {
            return new RexLiteral( PolyFloat.of( value.asNumber().floatValue() ), type, type.getPolyType(), true );
        }
        if ( value.isNumber() && type.getPolyType() == PolyType.DOUBLE ) {
            return new RexLiteral( PolyDouble.of( value.asNumber().doubleValue() ), type, PolyType.DOUBLE, true );
        }
        if ( value.isNumber() && (type.getPolyType() == PolyType.TINYINT || type.getPolyType() == PolyType.SMALLINT || type.getPolyType() == PolyType.INTEGER) ) {
            try {
                return new RexLiteral( PolyInteger.of( value.asNumber().intValue() ), type, type.getPolyType(), true );
            } catch ( ArithmeticException overflow ) {
                throw numericAssignmentOutOfRange( field, value, overflow );
            }
        }
        Pair<PolyValue, PolyType> converted = RexLiteral.convertType( value, type );
        return new RexLiteral( converted.left, type, converted.right, true );
    }


    private static PolyphenyDbException numericAssignmentOutOfRange( AlgDataTypeField field, PolyValue value, RuntimeException cause ) {
        return new PolyphenyDbException( "Value " + value + " is out of range for " + field.getType().getPolyType() + " column '" + field.getName() + "'.", cause, "22003" );
    }


    private static List<List<PolyValue>> readRows( AlgNode source, Statement statement, AlgDataType parameterRowType ) {
        return readRows( source, statement, parameterRowType, null, null );
    }


    private static List<List<PolyValue>> readRows( AlgNode source, Statement statement, AlgDataType parameterRowType,
            List<List<AssignmentInput>> assignmentInputs, LogicalTable insertTarget ) {
        DataContext dataContext = statement.getDataContext();
        List<Map<Long, PolyValue>> parameters = dataContext.getParameterValues();
        List<List<PolyValue>> rows = new ArrayList<>();
        if ( parameters.isEmpty() ) {
            readRows( source, statement, parameterRowType, Map.of(), rows, assignmentInputs, insertTarget );
            return rows;
        }
        for ( Map<Long, PolyValue> binding : parameters ) {
            readRows( source, statement, parameterRowType, binding, rows, assignmentInputs, insertTarget );
        }
        return rows;
    }


    private static void readRows(
            AlgNode source, Statement statement, AlgDataType parameterRowType, Map<Long, PolyValue> binding,
            List<List<PolyValue>> rows, List<List<AssignmentInput>> assignmentInputs, LogicalTable insertTarget ) {
        boolean parameterizeLiterals = assignmentInputs != null && RuntimeConfig.PARAMETERIZE_DML.getBoolean()
                && statement.getDataContext().getParameterValues().isEmpty();
        if ( source instanceof LogicalRelUnion union && union.all ) {
            for ( AlgNode input : union.getInputs() ) {
                readRows( input, statement, parameterRowType, binding, rows, assignmentInputs, insertTarget );
            }
            return;
        }
        if ( source instanceof LogicalRelValues values ) {
            for ( ImmutableList<RexLiteral> tuple : values.getTuples() ) {
                addSourceRow( rows, assignmentInputs, source, tuple,
                        new ArrayList<>( tuple.stream().map( RexLiteral::getValue ).toList() ), binding, parameterizeLiterals, true );
            }
            return;
        }
        if ( source instanceof LogicalRelProject project && project.getInput() instanceof LogicalRelValues values
                && values.getTuples().size() == 1 && project.getProjects().stream().allMatch( expression ->
                expression instanceof RexLiteral || expression instanceof RexDynamicParam param && binding.containsKey( param.getIndex() ) ) ) {
            List<PolyValue> row = new ArrayList<>();
            for ( RexNode expression : project.getProjects() ) {
                row.add( expression instanceof RexLiteral literal ? literal.getValue() : binding.get( ((RexDynamicParam) expression).getIndex() ) );
            }
            addSourceRow( rows, assignmentInputs, source, project.getProjects(), row, binding, parameterizeLiterals, true );
            return;
        }

        // A source SELECT is a query, whereas JDBC batch bindings are individual executions.
        // Execute it for each binding instead of submitting a JDBC batch of SELECT statements.
        DataContext context = statement.getDataContext();
        List<Map<Long, PolyValue>> originalValues = context.getParameterValues();
        Map<Long, AlgDataType> originalTypes = Map.copyOf( context.getParameterTypes() );
        try {
            context.setParameterValues( binding.isEmpty() ? List.of() : List.of( binding ) );
            List<? extends RexNode> expressions = source instanceof LogicalRelProject project ? project.getProjects() : List.of();
            AlgRoot query = AlgRoot.of( source, Kind.SELECT );
            AbstractQueryProcessor processor = insertTarget != null && !isScalarInsertSource( source )
                    && statement.getQueryProcessor() instanceof AbstractQueryProcessor candidate ? candidate : null;
            boolean rewriteSource = processor != null;
            PolyImplementation implementation = rewriteSource
                    ? processor.prepareMaterializedInsertSource( query, parameterRowType, insertTarget, binding )
                    : statement.getQueryProcessor().prepareQuery( query, parameterRowType, false, true, false );
            for ( List<PolyValue> row : implementation.execute( statement, -1 ).getAllRowsAndClose() ) {
                addSourceRow( rows, assignmentInputs, source, expressions, row, binding, parameterizeLiterals, !rewriteSource );
            }
        } finally {
            context.setParameterTypes( originalTypes );
            context.setParameterValues( originalValues );
        }
    }


    private static void addSourceRow( List<List<PolyValue>> rows, List<List<AssignmentInput>> assignmentInputs,
            AlgNode source, List<? extends RexNode> expressions, List<PolyValue> row, Map<Long, PolyValue> binding,
            boolean parameterizeLiterals, boolean evaluateTemporalCast ) {
        rows.add( row );
        if ( assignmentInputs == null ) {
            return;
        }
        AlgDataTypeFactory typeFactory = source.getCluster().getTypeFactory();
        boolean parameterizedValues = source instanceof LogicalRelValues && parameterizeLiterals;
        boolean scalarProject = source instanceof LogicalRelProject project && project.getInput() instanceof LogicalRelValues values
                && values.getTuples().size() == 1;
        List<AssignmentInput> inputs = new ArrayList<>( row.size() );
        for ( int i = 0; i < row.size(); i++ ) {
            RexNode expression = i < expressions.size() ? expressions.get( i ) : null;
            PolyValue value = row.get( i );
            if ( scalarProject && expression instanceof RexCall && PolyType.NUMERIC_TYPES.contains( expression.getType().getPolyType() )
                    && RexUtil.isConstant( expression ) ) {
                inputs.add( assignmentInput( expression, binding, parameterizeLiterals ) );
                continue;
            }
            if ( evaluateTemporalCast && needsTemporalSourceEvaluation( expression, value, parameterizeLiterals ) ) {
                inputs.add( assignmentInput( removeTemporalWidening( expression ), binding, parameterizeLiterals ) );
                continue;
            }
            if ( value == null || value.isNull() || !value.isNumber() ) {
                inputs.add( null );
                continue;
            }
            if ( parameterizedValues ) {
                AlgDataType type = source.getTupleType().getFields().get( i ).getType();
                inputs.add( PolyType.NUMERIC_TYPES.contains( type.getPolyType() )
                        ? new AssignmentInput( type, new RexDynamicParam( type, 0 ), Map.of( 0L, value ) ) : null );
                continue;
            }
            if ( parameterizeLiterals && scalarProject && expression instanceof RexLiteral literal
                    && PolyType.NUMERIC_TYPES.contains( literal.getType().getPolyType() ) ) {
                inputs.add( assignmentInput( literal, binding, true ) );
                continue;
            }
            if ( expression instanceof RexDynamicParam parameter ) {
                inputs.add( PolyType.NUMERIC_TYPES.contains( parameter.getType().getPolyType() )
                        ? new AssignmentInput( parameter.getType(), parameter, binding ) : null );
                continue;
            }
            PolyType sourceType = expression != null && PolyType.APPROX_TYPES.contains( expression.getType().getPolyType() )
                    ? expression.getType().getPolyType() : value.getType();
            AlgDataType inputType;
            if ( sourceType == PolyType.DECIMAL ) {
                BigDecimal decimal = value.asNumber().bigDecimalValue();
                int scale = Math.max( decimal.scale(), 0 );
                int precision = Math.max( decimal.precision() - Math.min( decimal.scale(), 0 ), scale );
                inputType = typeFactory.createPolyType( PolyType.DECIMAL, precision, scale );
            } else {
                inputType = typeFactory.createPolyType( sourceType );
            }
            // The normal SQL plan folds a CAST of a literal before it renders an inline approximate value.
            RexLiteral literal = null;
            if ( !parameterizeLiterals && expression != null && PolyType.APPROX_TYPES.contains( sourceType )
                    && RexUtil.isLiteral( expression, true ) ) {
                literal = expression instanceof RexLiteral folded ? folded : new RexLiteral( value, expression.getType(), sourceType, true );
            }
            inputs.add( new AssignmentInput( inputType, literal, Map.of() ) );
        }
        assignmentInputs.add( inputs );
    }


    private static RexNode removeTemporalWidening( RexNode expression ) {
        // An outer widening CAST can cause JDBC stores to infer a parameter's type
        // from that CAST and skip the narrower source conversion.
        while ( expression instanceof RexCall outer && outer.isA( Kind.CAST )
                && outer.getOperands().get( 0 ) instanceof RexCall inner && inner.isA( Kind.CAST )
                && outer.getType().getPolyType() == inner.getType().getPolyType()
                && outer.getType().getPrecision() >= inner.getType().getPrecision() ) {
            expression = inner;
        }
        return expression;
    }


    static boolean needsTemporalSourceEvaluation( RexNode expression, PolyValue value, boolean parameterizeLiterals ) {
        if ( expression == null || !isTimeType( expression.getType().getPolyType() ) ) {
            return false;
        }
        if ( expression instanceof RexCall ) {
            return isConstantTemporalCast( expression );
        }
        // An inline source literal may still carry milliseconds that its declared
        // precision trims. For a parameterized read, keep casts already applied by
        // the source adapter, whose rounding may differ from the destination's.
        if ( expression instanceof RexLiteral literal && (!parameterizeLiterals || value == null) ) {
            value = literal.getValue();
        }
        return (expression instanceof RexLiteral || expression instanceof RexDynamicParam)
                && value != null && !value.isNull() && isTimeType( value.getType() )
                && value.asTemporal().getMillisSinceEpoch() != null
                && value.asTemporal().getMillisSinceEpoch() % millisPerTimeUnit( expression.getType().getPrecision() ) != 0;
    }


    private static boolean isConstantTemporalCast( RexNode expression ) {
        return expression.isA( Kind.CAST ) && hasNarrowTemporalPrecision( expression )
                && RexUtil.isConstant( expression ) && !AbstractQueryProcessor.isVolatileInsertExpression( expression );
    }


    private static boolean hasNarrowTemporalPrecision( RexNode expression ) {
        if ( !isTimeType( expression.getType().getPolyType() ) ) {
            return false;
        }
        return millisPerTimeUnit( expression.getType().getPrecision() ) != 1
                || expression instanceof RexCall call && call.isA( Kind.CAST ) && hasNarrowTemporalPrecision( call.getOperands().get( 0 ) );
    }


    private static AssignmentInput assignmentInput( RexNode expression, Map<Long, PolyValue> binding, boolean parameterizeLiterals ) {
        if ( !parameterizeLiterals ) {
            return new AssignmentInput( expression.getType(), expression, binding );
        }
        // Rewrite literals exactly as for ordinary INSERT, before rendering on the store.
        int firstIndex = Math.toIntExact( binding.keySet().stream().mapToLong( Long::longValue ).max().orElse( -1 ) + 1 );
        QueryParameterizer parameterizer = new QueryParameterizer( firstIndex, List.of(), false );
        RexNode parameterized = expression.accept( parameterizer );
        Map<Long, PolyValue> values = new HashMap<>( binding );
        parameterizer.getValues().values().forEach( parameters -> {
            DataContext.ParameterValue parameter = parameters.get( 0 );
            values.put( parameter.index(), parameter.value() );
        } );
        return new AssignmentInput( expression.getType(), parameterized, values );
    }


    private record AssignmentInput( AlgDataType type, RexNode expression, Map<Long, PolyValue> parameters ) {
    }


    private record ColumnLayout( long id, String name, AlgDataType type, boolean nullable, LogicalDefaultValue defaultValue, IdentityColumn.Mode mode ) {
    }


    private record IdentityField( int columnIndex, int flagIndex, IdentityColumn definition, PolyType type ) {
    }

}
