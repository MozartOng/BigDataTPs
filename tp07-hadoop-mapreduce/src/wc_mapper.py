import sys
import re

# Hadoop Streaming sends the input file to this script line by line on stdin.
for line in sys.stdin:
    # Lowercase the line, then pull out the words (letters, digits, apostrophes).
    for word in re.findall(r"[A-Za-z0-9']+", line.lower()):
        # Emit one key-value pair per word: key<TAB>value
        print(f"{word}\t1")
