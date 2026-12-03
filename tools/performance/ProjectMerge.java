import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.LongSupplier;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.logical.relational.LogicalRelProject;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.algebra.type.AlgDataTypeFieldImpl;
import org.polypheny.db.algebra.type.AlgRecordType;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.Contexts;
import org.polypheny.db.plan.ConventionTraitDef;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.schema.trait.ModelTraitDef;
import org.polypheny.db.tools.AlgBuilder;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

public class ProjectMerge {
    public static LongSupplier coldRowTypes(int width, int count) {
        AlgDataType integer = AlgDataTypeFactory.DEFAULT.createPolyType(PolyType.INTEGER);
        List<AlgDataTypeField> fields = new ArrayList<>();
        for (int i = 0; i < width; i++) {
            fields.add(new AlgDataTypeFieldImpl((long) i, "column_" + i, i, integer));
        }
        AlgRecordType[] rows = new AlgRecordType[count];
        return () -> {
            for (int i = 0; i < count; i++) {
                rows[i] = new AlgRecordType(fields);
            }
            long checksum = 0;
            for (int i = 0; i < count; i++) {
                checksum += rows[i].getFieldIds().get(i % width);
            }
            return checksum;
        };
    }

    public static LongSupplier create(int width, int projections) {
        if (PolyphenyHomeDirManager.getMode() == null) {
            PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        }
        VolcanoPlanner planner = new VolcanoPlanner();
        planner.addAlgTraitDef(ConventionTraitDef.INSTANCE);
        planner.addAlgTraitDef(ModelTraitDef.INSTANCE);
        AlgDataTypeFactory factory = AlgDataTypeFactory.DEFAULT;
        AlgCluster cluster = AlgCluster.create(planner, new RexBuilder(factory), planner.emptyTraitSet(), null);
        AlgDataType integer = factory.createPolyType(PolyType.INTEGER);
        var type = factory.builder();
        List<RexNode> refs = new ArrayList<>();
        List<String> names = new ArrayList<>();
        for (int i = 0; i < width; i++) {
            type.add("column_" + i, null, integer);
            refs.add(new RexIndexRef(i, integer));
            names.add("alias_" + i);
        }
        AlgNode input = LogicalRelProject.create(LogicalRelValues.createEmpty(cluster, type.build()), refs, names);
        Collections.reverse(refs);
        AlgBuilder builder = AlgBuilder.proto(Contexts.EMPTY_CONTEXT).create(cluster, null);
        return () -> {
            long checksum = 0;
            for (int i = 0; i < projections; i++) {
                AlgNode result = builder.push(input).project(refs).build();
                checksum += result.getTupleType().getFieldNames().hashCode();
            }
            return checksum;
        };
    }
}
