
import org.apache.spark.sql.SparkSession;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import java.io.File;
import static org.junit.Assert.assertTrue;

import fr.esilv.DailyIntegrationJob;

public class DailyIntegrationJobTest {
    private static SparkSession spark;

    @BeforeClass
    public static void setUp() {
        spark = SparkSession.builder()
                .appName("test-bal-daily-integration")
                .master("local[1]")
                .getOrCreate();
    }

    @AfterClass
    public static void tearDown() {
        if (spark != null) spark.stop();
    }

    @Test
    public void testRunCreatesOutput() throws Exception {
        String testDay = "2025-01-01";
        String testCsv = "src/test/resources/test-bal.csv";
        java.nio.file.Path tempBaseDir = java.nio.file.Files.createTempDirectory("dailyintegrationjobtest-");
        try {
            DailyIntegrationJob.run(spark, testDay, testCsv, tempBaseDir.toString());
            File latest = new File(tempBaseDir.toString() + "/bal_latest");
            assertTrue(latest.exists());
        } finally {
            deleteRecursively(tempBaseDir.toFile());
        }
    }

    private static void deleteRecursively(File file) {
        if (file.isDirectory()) {
            for (File child : file.listFiles()) {
                deleteRecursively(child);
            }
        }
        file.delete();
    }
}

