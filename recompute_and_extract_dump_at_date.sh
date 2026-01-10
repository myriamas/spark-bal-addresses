#!/bin/bash
# Usage: recompute_and_extract_dump_at_date.sh <date> <outputDir>

if [ "$#" -ne 2 ]; then
  echo "Usage: $0 <date> <outputDir>"
  exit 1
fi

DATE="$1"
OUTPUTDIR="$2"

spark-submit --class fr.esilv.SparkMain --master local[2] target/bal-spark-1.0-SNAPSHOT.jar recompute-dump "$DATE" "$OUTPUTDIR"
