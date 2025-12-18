package fr.esilv;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;

public final class FileUtils {
    private FileUtils() {}

    public static boolean exists(Configuration hadoopConf, String path) {
        try {
            FileSystem fs = FileSystem.get(hadoopConf);
            return fs.exists(new Path(path));
        } catch (IOException e) {
            throw new RuntimeException("Failed to check path existence: " + path, e);
        }
    }
}
