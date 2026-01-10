
import org.apache.spark.sql.SparkSession;
import org.junit.*;
import java.io.File;
import static org.junit.Assert.*;

import org.apache.spark.sql.AnalysisException;

import fr.esilv.DailyIntegrationJob;
import fr.esilv.RecomputeDumpJob;

public class RecomputeDumpJobTest {
    private static SparkSession spark;
    private java.nio.file.Path tempBaseDir;
    private java.nio.file.Path tempOutDir;

    @BeforeClass
    public static void setUp() {
        spark = SparkSession.builder()
                .appName("test-recompute-dump-job")
                .master("local[1]")
                .getOrCreate();
    }

    @Before
    public void createTempDirsAndDiff() throws Exception {
        tempBaseDir = java.nio.file.Files.createTempDirectory("recomputedumpjobtest-base-");
        tempOutDir = java.nio.file.Files.createTempDirectory("recomputedumpjobtest-out-");
        // Toujours régénérer le diff avant chaque test
        DailyIntegrationJob.run(spark, "2025-01-01", "src/test/resources/test-bal.csv", tempBaseDir.toString());
    }

    @After
    public void cleanupTempDirs() throws Exception {
        if (tempOutDir != null) deleteRecursively(tempOutDir.toFile());
        if (tempBaseDir != null) deleteRecursively(tempBaseDir.toFile());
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
    public void testRecomputeDumpJobRunsAndCreatesOutput() {
        RecomputeDumpJob.run(spark, "2025-01-01", tempBaseDir.toString(), tempOutDir.toString());
        File out = new File(tempOutDir.toString());
        assertTrue(out.exists());
    }

    @Test(expected = AnalysisException.class)
    public void testRecomputeDumpJobFailsIfMissing() {
        // Doit lever une exception si le diff n'existe pas
        RecomputeDumpJob.run(spark, "2099-01-01", "target/does-not-exist", tempOutDir.toString());
    }
}

