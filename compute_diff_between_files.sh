#!/bin/bash
# Usage: compute_diff_between_files.sh <parquetDir1> <parquetDir2>

if [ "$#" -ne 2 ]; then
  echo "Usage: $0 <parquetDir1> <parquetDir2>"
  exit 1
fi

DIR1="$1"
DIR2="$2"

spark-submit --class fr.esilv.SparkMain --master local[2] target/bal-spark-1.0-SNAPSHOT.jar diff-between "$DIR1" "$DIR2" diff-output
