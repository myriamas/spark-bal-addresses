
# spark-bal-addresses

This project provides an automated Spark-based solution for efficient, long-term storage and historical reconstruction of French BAL addresses, using incremental diffs and Parquet/Hive partitioning.

## Features

1. **Daily Integration**: Loads a new CSV dump, computes the incremental diff, and updates the latest snapshot and daily diff partition.
2. **Daily Report**: Prints aggregate statistics (e.g., total addresses per department) on the latest data.
3. **Recompute Dump at Date**: Reconstructs the full dataset as of a given date from the diffs.
4. **Diff Between Two Datasets**: Computes differences between two Parquet datasets.

## Build

```
mvn clean install
```

## Usage

All jobs are run via Spark submit with the shaded JAR:

```
spark-submit --class fr.esilv.SparkMain --master local[2] target/bal-spark-1.0-SNAPSHOT.jar <command> [args...]
```

### Commands

- `daily-integrate <day> <csvFile>`: Integrate a new CSV dump for the given day.
- `report`: Print statistics on the latest data.
- `recompute-dump <day> <outputDir>`: Recompute the full dump as of a specific day.
- `diff-between <parquetDir1> <parquetDir2>`: Compute differences between two Parquet datasets.

## Shell Scripts

The following scripts wrap the Spark commands for easier use:

- `run_daily_file_integration.sh <date> <csvFile>`
- `run_report.sh`
- `recompute_and_extract_dump_at_date.sh <date> <outputDir>`
- `compute_diff_between_files.sh <parquetDir1> <parquetDir2>`

## Integration Test

The `integration_test.sh` script simulates 50 days of daily integration and reporting, then tests dump recomputation and diffing:

```
./integration_test.sh
```

## Output Structure

- `bal.db/bal_diff/day=YYYY-MM-DD/`: Daily diffs as Parquet files
- `bal.db/bal_latest/`: Latest snapshot as Parquet

## Notes

- You must have Spark and Java 21 installed.
- The scripts are written for Bash (Linux/Mac). On Windows, use WSL or adapt to `.bat` files.

## Example

```
./run_daily_file_integration.sh 2025-01-01 c:/data/dump-2025-01-01
./run_report.sh
./recompute_and_extract_dump_at_date.sh 2025-01-24 c:/temp/dumpA
./compute_diff_between_files.sh c:/temp/dumpA c:/temp/dumpB
```

## Screenshots/Results

Please see the output in the console and the generated Parquet files in the output directories.
You can also check the report of the project that contains all the details and outputs : spark.pdf

