package fr.esilv;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Column;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.*;

public final class DailyIntegrationJob {
    private DailyIntegrationJob() {}

    public static void run(SparkSession spark, String day, String csvPath, String baseDir) {
        String diffDir = baseDir + "/bal_diff";
        String diffDayDir = diffDir + "/day=" + day;
        String latestDir = baseDir + "/bal_latest";

        Dataset<Row> newSnapshot = readBalCsv(spark, csvPath).cache();

        boolean latestExists = FileUtils.exists(spark.sparkContext().hadoopConfiguration(), latestDir);

        Dataset<Row> diff;
        if (!latestExists) {
            Dataset<Row> withOp = newSnapshot.withColumn("op", lit("INSERT"));

            Column[] rest = columnsExceptKey(withOp);
            Column[] all = new Column[2 + rest.length];
            all[0] = col("op");
            all[1] = col(BalSchema.KEY_COL);
            System.arraycopy(rest, 0, all, 2, rest.length);

            diff = withOp.select(all);
        } else {
            Dataset<Row> oldSnapshot = spark.read().parquet(latestDir).selectExpr(BalSchema.COLS.toArray(new String[0]));
            diff = DiffComputer.computeDailyDiff(oldSnapshot, newSnapshot);
        }

        diff.coalesce(1)
                .write()
                .mode("overwrite")
                .parquet(diffDayDir);

        newSnapshot.selectExpr(BalSchema.COLS.toArray(new String[0]))
                .coalesce(1)
                .write()
                .mode("overwrite")
                .parquet(latestDir);

        long nNew = newSnapshot.count();
        long nDiff = diff.count();

        System.out.println("Daily integration done.");
        System.out.println("day=" + day);
        System.out.println("new_snapshot_count=" + nNew);
        System.out.println("diff_count=" + nDiff);
        System.out.println("diff_path=" + diffDayDir);
        System.out.println("latest_path=" + latestDir);
    }

    private static Dataset<Row> readBalCsv(SparkSession spark, String csvPath) {
        Dataset<Row> df = spark.read()
                .option("header", "true")
                .option("sep", ";")
                .option("quote", "\"")
                .option("escape", "\"")
                .option("multiLine", "false")
                .option("mode", "PERMISSIVE")
                .csv(csvPath);

        for (String c : BalSchema.COLS) {
            if (!hasColumn(df, c)) {
                throw new IllegalArgumentException("Missing expected column in CSV: " + c);
            }
        }

        return df.selectExpr(BalSchema.COLS.toArray(new String[0]));
    }

    private static boolean hasColumn(Dataset<Row> df, String name) {
        for (String c : df.columns()) {
            if (c.equals(name)) return true;
        }
        return false;
    }

    private static org.apache.spark.sql.Column[] columnsExceptKey(Dataset<Row> df) {
        java.util.List<org.apache.spark.sql.Column> cols = new java.util.ArrayList<>();
        for (String c : BalSchema.COLS) {
            if (c.equals(BalSchema.KEY_COL)) continue;
            cols.add(col(c));
        }
        return cols.toArray(new org.apache.spark.sql.Column[0]);
    }
}
