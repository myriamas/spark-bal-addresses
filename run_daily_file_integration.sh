#!/bin/bash
# Usage: run_daily_file_integration.sh <date> <csvFile>

if [ "$#" -ne 2 ]; then
  echo "Usage: $0 <date> <csvFile>"
  exit 1
fi

DATE="$1"
CSVFILE="$2"

spark-submit --conf "spark.driver.extraJavaOptions=--add-exports java.base/sun.nio.ch=ALL-UNNAMED" --class fr.esilv.SparkMain --master local[2] target/bal-spark-1.0-SNAPSHOT.jar daily-integrate "$DATE" "$CSVFILE"