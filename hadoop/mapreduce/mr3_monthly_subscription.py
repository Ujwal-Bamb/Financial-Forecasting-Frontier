"""MapReduce Job 3: Clients contacted per month and term-deposit subscription status (y)."""
import csv
import sys
from collections import defaultdict


def mapper(lines):
    reader = csv.reader(lines)
    for row in reader:
        if not row or row[0] == "age" or len(row) < 17:
            continue
        month = row[10].strip()
        y = row[16].strip()
        yield "{}|{}\t1".format(month, y)


def reducer(mapped_lines):
    counts = defaultdict(int)
    for line in mapped_lines:
        parts = line.strip().split("\t")
        if len(parts) == 2:
            counts[parts[0]] += int(parts[1])
    for key in sorted(counts):
        yield "{}\t{}".format(key, counts[key])


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "mapper"
    fn = mapper if mode == "mapper" else reducer
    for out in fn(sys.stdin):
        print(out)
