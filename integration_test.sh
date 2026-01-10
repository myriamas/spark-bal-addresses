#!/bin/bash
# Integration test script for 50 days of dumps

for n in $(seq 0 49); do
    day=$(date -d "2025-01-01 +${n} day" +%Y-%m-%d)
    echo "processing day: ${day}"
    ./run_daily_file_integration.sh  ${day}  c:/data/dump-${day}
    ./run_report.sh
    echo "---"
done

./recompute_and_extract_dump_at_date.sh 2025-01-24 c:/temp/dumpA
./recompute_and_extract_dump_at_date.sh 2025-02-10 c:/temp/dumpB

./compute_diff_between_files.sh c:/temp/dumpA  c:/temp/dumpB
