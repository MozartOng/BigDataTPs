import sys

current_word = None
current_count = 0

# Input arrives sorted by key, so identical words are next to each other.
for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue
    word, value = line.split("\t", 1)
    count = int(value)

    if current_word == word:
        # Same word as before: keep adding.
        current_count += count
    else:
        # The word changed: print the finished one, start the new one.
        if current_word is not None:
            print(f"{current_word}\t{current_count}")
        current_word = word
        current_count = count

# The loop never prints the last word, so do it here.
if current_word is not None:
    print(f"{current_word}\t{current_count}")
