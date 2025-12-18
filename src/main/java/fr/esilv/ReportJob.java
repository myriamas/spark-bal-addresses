package fr.esilv;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.*;

public final class ReportJob {
    private ReportJob() {}

    public static void run(SparkSession spark, String baseDir) {
        String latestDir = baseDir + "/bal_latest";

        boolean latestExists = FileUtils.exists(spark.sparkContext().hadoopConfiguration(), latestDir);
        if (!latestExists) {
            throw new IllegalStateException("latest snapshot not found: " + latestDir);
        }

        Dataset<Row> latest = spark.read()
                .parquet(latestDir)
                .select(
                        col(BalSchema.KEY_COL).alias("id"),
                        col("commune_insee"),
                        col("voie_nom")
                );

        // Department code: 97x / 98x are 3 digits, others are 2 (handles 2A/2B too)
        Dataset<Row> withDept = latest.withColumn(
                "departement",
                when(substring(col("commune_insee"), 1, 2).equalTo(lit("97"))
                                .or(substring(col("commune_insee"), 1, 2).equalTo(lit("98"))),
                        substring(col("commune_insee"), 1, 3))
                        .otherwise(substring(col("commune_insee"), 1, 2))
        );

        Row agg = withDept.agg(
                count(lit(1)).alias("total_rows"),
                approx_count_distinct(col("commune_insee")).alias("approx_distinct_commune_insee"),
                approx_count_distinct(col("voie_nom")).alias("approx_distinct_voie_nom")
        ).first();

        System.out.println("REPORT");
        System.out.println("latest_path=" + latestDir);
        System.out.println("total_rows=" + agg.getLong(0));
        System.out.println("approx_distinct_commune_insee=" + agg.getLong(1));
        System.out.println("approx_distinct_voie_nom=" + agg.getLong(2));
        System.out.println("addresses_per_departement:");

        withDept.groupBy(col("departement"))
                .count()
                .orderBy(col("departement"))
                .show(200, false); // affiche tout (departements <= 101)
    }
}
