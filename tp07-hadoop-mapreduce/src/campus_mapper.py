import sys
import csv

reader = csv.reader(sys.stdin)
for row in reader:
    # Skip empty lines and the header row.
    if not row or row[0] == "event_id":
        continue
    # Skip malformed rows (we expect exactly 5 columns).
    if len(row) != 5:
        continue
    event_id, student_id, event_type, department, event_time = row
    # Keep only check-in events.
    if event_type.strip() == "check-in":
        print(f"{department.strip()}\t1")
