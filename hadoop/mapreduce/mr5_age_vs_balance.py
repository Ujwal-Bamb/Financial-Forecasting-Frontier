"""MapReduce Job 5: Relationship between client age bracket and account balance."""
import csv
import sys
from collections import defaultdict


def mapper(lines):
    reader = csv.reader(lines)
    for row in reader:
        if not row or row[0] == "age" or len(row) < 6:
            continue
        try:
            age = int(row[0])
            balance = float(row[5])
            bucket = "<30" if age < 30 else ("30-60" if age <= 60 else ">60")
            yield "{}\t{}".format(bucket, balance)
        except ValueError:
            continue


def reducer(mapped_lines):
    totals = defaultdict(float)
    counts = defaultdict(int)
    for line in mapped_lines:
        parts = line.strip().split("\t")
        if len(parts) == 2:
            totals[parts[0]] += float(parts[1])
            counts[parts[0]] += 1
    for bucket in sorted(totals):
        avg = totals[bucket] / counts[bucket]
        yield "{}\t{:.2f}\t(count={})".format(bucket, avg, counts[bucket])


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "mapper"
    fn = mapper if mode == "mapper" else reducer
    for out in fn(sys.stdin):
        print(out)
