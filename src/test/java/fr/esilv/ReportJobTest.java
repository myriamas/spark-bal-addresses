
import org.apache.spark.sql.SparkSession;
import org.junit.*;
import java.io.File;

import fr.esilv.DailyIntegrationJob;
import fr.esilv.ReportJob;

public class ReportJobTest {
    private static SparkSession spark;
    private java.nio.file.Path tempDir;

    @BeforeClass
    public static void setUp() {
        spark = SparkSession.builder()
                .appName("test-report-job")
                .master("local[1]")
                .getOrCreate();
    }

    @Before
    public void createTempDirAndSnapshot() throws Exception {
        tempDir = java.nio.file.Files.createTempDirectory("reportjobtest-");
        // Toujours régénérer le snapshot avant chaque test
        DailyIntegrationJob.run(spark, "2025-01-01", "src/test/resources/test-bal.csv", tempDir.toString());
    }

    @After
    public void cleanupTempDir() throws Exception {
        if (tempDir != null) {
            deleteRecursively(tempDir.toFile());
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

    @AfterClass
    public static void tearDown() {
        if (spark != null) spark.stop();
    }

    @Test
    public void testReportJobRunsWithoutError() {
        // Doit s'exécuter sans lever d'exception
        ReportJob.run(spark, tempDir.toString());
    }

    @Test(expected = IllegalStateException.class)
    public void testReportJobFailsIfMissing() {
        // Doit lever une exception si le snapshot n'existe pas
        ReportJob.run(spark, "target/does-not-exist");
    }
}

