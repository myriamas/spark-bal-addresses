package fr.esilv;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public final class DiffBetweenJob {
    private DiffBetweenJob() {}

    public static void run(SparkSession spark, String parquetDirOld, String parquetDirNew, String outputDir) {

        Dataset<Row> oldSnapshot = spark.read()
                .parquet(parquetDirOld)
                .selectExpr(BalSchema.COLS.toArray(new String[0]));

        Dataset<Row> newSnapshot = spark.read()
                .parquet(parquetDirNew)
                .selectExpr(BalSchema.COLS.toArray(new String[0]));

        Dataset<Row> diff = DiffComputer.computeDailyDiff(oldSnapshot, newSnapshot);

        diff.coalesce(1)
                .write()
                .mode("overwrite")
                .parquet(outputDir);

        long total = diff.count();

        System.out.println("DIFF_BETWEEN_DONE");
        System.out.println("old_dir=" + parquetDirOld);
        System.out.println("new_dir=" + parquetDirNew);
        System.out.println("output_dir=" + outputDir);
        System.out.println("total_rows=" + total);
    }
}
