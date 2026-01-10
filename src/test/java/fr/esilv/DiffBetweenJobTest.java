
import org.apache.spark.sql.SparkSession;
import org.junit.*;
import java.io.File;

import static org.junit.Assert.*;

import fr.esilv.DailyIntegrationJob;
import fr.esilv.DiffBetweenJob;

public class DiffBetweenJobTest {
    private static SparkSession spark;
    private java.nio.file.Path tempOldDir;
    private java.nio.file.Path tempNewDir;
    private java.nio.file.Path tempOutDir;

    @BeforeClass
    public static void setUp() {
        spark = SparkSession.builder()
                .appName("test-diff-between-job")
                .master("local[1]")
                .getOrCreate();
    }

    @Before
    public void createTempDirsAndSnapshots() throws Exception {
        tempOldDir = java.nio.file.Files.createTempDirectory("diffbetweenjobtest-old-");
        tempNewDir = java.nio.file.Files.createTempDirectory("diffbetweenjobtest-new-");
        tempOutDir = java.nio.file.Files.createTempDirectory("diffbetweenjobtest-out-");
        // Générer deux snapshots différents pour le test
        DailyIntegrationJob.run(spark, "2025-01-01", "src/test/resources/test-bal.csv", tempOldDir.toString());
        DailyIntegrationJob.run(spark, "2025-01-02", "src/test/resources/test-bal.csv", tempNewDir.toString());
    }

    @After
    public void cleanupTempDirs() throws Exception {
        if (tempOutDir != null) deleteRecursively(tempOutDir.toFile());
        if (tempOldDir != null) deleteRecursively(tempOldDir.toFile());
        if (tempNewDir != null) deleteRecursively(tempNewDir.toFile());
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
    public void testDiffBetweenJobRunsAndCreatesOutput() {
        DiffBetweenJob.run(spark, tempOldDir.toString() + "/bal_latest", tempNewDir.toString() + "/bal_latest", tempOutDir.toString());
        File out = new File(tempOutDir.toString());
        assertTrue(out.exists());
    }
}
