package fr.esilv;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.*;

public final class RecomputeDumpJob {
    private RecomputeDumpJob() {}

    public static void run(SparkSession spark, String dateStr, String baseDir, String outputDir) {
        String diffDir = baseDir + "/bal_diff";

        Dataset<Row> diffs = spark.read()
                .parquet(diffDir)
                .filter(col("day").leq(lit(dateStr)))
                .select(selectColsForDiff());

        Dataset<Row> latestPerKey = diffs
                .groupBy(col(BalSchema.KEY_COL))
                .agg(
                        max_by(
                                struct(structPayloadCols()),
                                col("day")
                        ).alias("s")
                )
                .select(col("s.*"));

        Dataset<Row> snapshot = latestPerKey
                .filter(not(col("op").equalTo(lit("DELETE"))))
                .drop("op", "day");

        snapshot.coalesce(1)
                .write()
                .mode("overwrite")
                .parquet(outputDir);

        System.out.println("RECOMPUTE_DUMP_DONE");
        System.out.println("as_of_date=" + dateStr);
        System.out.println("diff_dir=" + diffDir);
        System.out.println("output_dir=" + outputDir);
        System.out.println("rows=" + snapshot.count());
    }

    private static org.apache.spark.sql.Column[] selectColsForDiff() {
        List<org.apache.spark.sql.Column> cols = new ArrayList<>();
        cols.add(col("day"));
        cols.add(col("op"));
        cols.add(col(BalSchema.KEY_COL));
        for (String c : BalSchema.COLS) {
            if (c.equals(BalSchema.KEY_COL)) continue;
            cols.add(col(c));
        }
        return cols.toArray(new org.apache.spark.sql.Column[0]);
    }

    private static org.apache.spark.sql.Column[] structPayloadCols() {
        List<org.apache.spark.sql.Column> cols = new ArrayList<>();
        cols.add(col("day"));
        cols.add(col("op"));
        cols.add(col(BalSchema.KEY_COL));
        for (String c : BalSchema.COLS) {
            if (c.equals(BalSchema.KEY_COL)) continue;
            cols.add(col(c));
        }
        return cols.toArray(new org.apache.spark.sql.Column[0]);
    }
}
