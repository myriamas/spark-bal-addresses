package fr.esilv;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.*;

public final class DiffComputer {
    private DiffComputer() {}

    public static Dataset<Row> computeDailyDiff(Dataset<Row> oldDf, Dataset<Row> newDf) {
        String k = BalSchema.KEY_COL;

        Dataset<Row> oldWithHash = withRowHash(oldDf, "old_hash", "old_");
        Dataset<Row> newWithHash = withRowHash(newDf, "new_hash", "new_");

        Dataset<Row> joined = oldWithHash.join(newWithHash, oldWithHash.col("old_" + k).equalTo(newWithHash.col("new_" + k)), "full_outer");

        Column oldKey = col("old_" + k);
        Column newKey = col("new_" + k);

        Column isInsert = oldKey.isNull().and(newKey.isNotNull());
        Column isDelete = oldKey.isNotNull().and(newKey.isNull());
        Column isUpdate = oldKey.isNotNull()
                .and(newKey.isNotNull())
                .and(col("old_hash").notEqual(col("new_hash")));

        Dataset<Row> diff = joined
                .withColumn("op",
                        when(isInsert, lit("INSERT"))
                                .when(isDelete, lit("DELETE"))
                                .when(isUpdate, lit("UPDATE"))
                                .otherwise(lit(null))
                )
                .filter(col("op").isNotNull());

        List<Column> selectCols = new ArrayList<>();
        selectCols.add(col("op"));

        selectCols.add(coalesce(newKey, oldKey).alias(k));

        for (String c : BalSchema.COLS) {
            if (c.equals(k)) continue;
            selectCols.add(coalesce(col("new_" + c), col("old_" + c)).alias(c));
        }

        return diff.select(selectCols.toArray(new Column[0]));
    }

    private static Dataset<Row> withRowHash(Dataset<Row> df, String hashCol, String prefix) {
        Dataset<Row> renamed = df;
        for (String c : BalSchema.COLS) {
            renamed = renamed.withColumnRenamed(c, prefix + c);
        }

        List<Column> safeCols = new ArrayList<>();
        for (String c : BalSchema.COLS) {
            if (c.equals(BalSchema.KEY_COL)) continue;
            safeCols.add(coalesce(col(prefix + c).cast("string"), lit("∅")));
        }

        Column hash = sha2(concat_ws("||", safeCols.toArray(new Column[0])), 256);
        return renamed.withColumn(hashCol, hash);
    }
}
