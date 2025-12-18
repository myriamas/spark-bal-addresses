package fr.esilv;

import org.apache.spark.sql.SparkSession;

public final class SparkMain {

    public static void main(String[] args) {
        if (args.length == 0) {
            System.err.println("Usage: fr.esilv.SparkMain <command> [args...]");
            System.exit(1);
        }

        String command = args[0];

        SparkSession spark = SparkSession.builder()
                .appName("spark-bal-addresses")
                .enableHiveSupport()
                .getOrCreate();

        try {
            switch (command) {
                case "daily-integrate":
                    if (args.length != 3) {
                        throw new IllegalArgumentException("daily-integrate requires: <day> <csvFile>");
                    }
                    DailyIntegrationJob.run(spark, args[1], args[2], "bal.db");
                    break;

                case "report":
                    if (args.length != 1) {
                        throw new IllegalArgumentException("report requires no additional args");
                    }
                    ReportJob.run(spark, "bal.db");
                    break;

                case "diff":
                    if (args.length != 2) {
                        throw new IllegalArgumentException("diff requires: <day>");
                    }
                    DiffJob.run(spark, args[1], "bal.db");
                    break;

                case "recompute-dump":
                    if (args.length != 3) {
                        throw new IllegalArgumentException("recompute-dump requires: <day> <outputDir>");
                    }
                    RecomputeDumpJob.run(spark, args[1], "bal.db", args[2]);
                    break;

                default:
                    throw new IllegalArgumentException("Unknown command: " + command);
            }
        } finally {
            spark.stop();
        }
    }
}
