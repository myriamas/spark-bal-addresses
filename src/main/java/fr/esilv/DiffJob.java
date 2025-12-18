package fr.esilv;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.spark.sql.functions.col;

public final class DiffJob {
    private DiffJob() {}

    public static void run(SparkSession spark, String day, String baseDir) {
        String diffDayDir = baseDir + "/bal_diff/day=" + day;

        boolean diffExists = FileUtils.exists(spark.sparkContext().hadoopConfiguration(), diffDayDir);
        if (!diffExists) {
            throw new IllegalStateException("diff not found: " + diffDayDir);
        }

        Dataset<Row> diff = spark.read()
                .parquet(diffDayDir)
                .select(col("op"));

        List<Row> rows = diff.groupBy(col("op")).count().collectAsList();

        Map<String, Long> counts = new HashMap<>();
        long total = 0L;
        for (Row r : rows) {
            String op = r.isNullAt(0) ? "NULL" : r.getString(0);
            long c = r.getLong(1);
            counts.put(op, c);
            total += c;
        }

        System.out.println("DIFF");
        System.out.println("day=" + day);
        System.out.println("diff_path=" + diffDayDir);
        System.out.println("total_rows=" + total);
        System.out.println("count_INSERT=" + counts.getOrDefault("INSERT", 0L));
        System.out.println("count_UPDATE=" + counts.getOrDefault("UPDATE", 0L));
        System.out.println("count_DELETE=" + counts.getOrDefault("DELETE", 0L));
    }
}
