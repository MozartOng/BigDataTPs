import random
from datetime import datetime, timedelta

random.seed(42)  # reproducible data
departments = ["Computer Science", "Mathematics", "Physics", "Biology", "Chemistry"]
# check-in is more common than the others, like real campus data
types = ["check-in"] * 7 + ["open-course"] * 2 + ["library-entry"]
start = datetime(2026, 11, 10, 7, 30)

with open("data/campus_events_large.csv", "w") as f:
    f.write("event_id,student_id,event_type,department,event_time\n")
    for i in range(1, 20001):
        student = f"S{random.randint(100, 999)}"
        etype = random.choice(types)
        dept = random.choice(departments)
        ts = start + timedelta(seconds=random.randint(0, 3 * 3600))
        f.write(f"{i},{student},{etype},{dept},{ts.strftime('%Y-%m-%dT%H:%M:%SZ')}\n")
