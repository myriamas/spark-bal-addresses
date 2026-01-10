#!/bin/bash
# Usage: run_report.sh

spark-submit --class fr.esilv.SparkMain --master local[2] target/bal-spark-1.0-SNAPSHOT.jar report
