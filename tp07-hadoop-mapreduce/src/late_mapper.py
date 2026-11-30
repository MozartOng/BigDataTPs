import sys
import csv
from datetime import datetime, time

reader = csv.reader(sys.stdin)
for row in reader:
    if not row or row[0] == "event_id" or len(row) != 5:
        continue
    event_id, student_id, event_type, department, event_time = row
    if event_type.strip() != "check-in":
        continue
    # Timestamps end in Z (UTC); fromisoformat wants +00:00 instead.
    ts = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
    # Strictly later than 08:15:00 counts as late.
    if ts.time().replace(tzinfo=None) > time(8, 15):
        print(f"{student_id}\t{department}\t{event_time}")
