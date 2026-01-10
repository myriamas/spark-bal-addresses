
import org.apache.spark.sql.SparkSession;
import org.junit.*;
import java.io.File;
import static org.junit.Assert.*;

import fr.esilv.DailyIntegrationJob;
import fr.esilv.DiffJob;

public class DiffJobTest {
    private static SparkSession spark;
    private java.nio.file.Path tempBaseDir;
    private static final String DAY = "2025-01-01";

    @BeforeClass
    public static void setUp() {
        spark = SparkSession.builder()
                .appName("test-diff-job")
                .master("local[1]")
                .getOrCreate();
    }

    @Before
    public void createTempDirAndDiff() throws Exception {
        tempBaseDir = java.nio.file.Files.createTempDirectory("diffjobtest-base-");
        // Toujours régénérer le diff avant chaque test
        DailyIntegrationJob.run(spark, DAY, "src/test/resources/test-bal.csv", tempBaseDir.toString());
    }

    @After
    public void cleanupTempDir() throws Exception {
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
    public void testDiffJobRunsAndPrints() {
        // Doit s'exécuter sans exception si le diff existe
        DiffJob.run(spark, DAY, tempBaseDir.toString());
        File diffDir = new File(tempBaseDir.toString() + "/bal_diff/day=" + DAY);
        assertTrue(diffDir.exists());
    }

    @Test(expected = IllegalStateException.class)
    public void testDiffJobFailsIfMissing() {
        // Doit lever une exception si le diff n'existe pas
        DiffJob.run(spark, "2099-01-01", tempBaseDir.toString());
    }
}

