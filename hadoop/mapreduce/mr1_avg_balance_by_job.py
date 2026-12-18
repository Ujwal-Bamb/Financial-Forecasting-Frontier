"""MapReduce Job 1: Average account balance for each job type (Hadoop Streaming)."""
import csv
import sys
from collections import defaultdict


def mapper(lines):
    reader = csv.reader(lines)
    for row in reader:
        if not row or row[0] == "age" or len(row) < 6:
            continue
        job = row[1].strip()
        try:
            balance = float(row[5])
            yield "{}\t{}".format(job, balance)
        except ValueError:
            continue


def reducer(mapped_lines):
    totals = defaultdict(float)
    counts = defaultdict(int)
    for line in mapped_lines:
        parts = line.strip().split("\t")
        if len(parts) != 2:
            continue
        job, bal = parts[0], float(parts[1])
        totals[job] += bal
        counts[job] += 1
    for job in sorted(totals):
        avg = totals[job] / counts[job]
        yield "{}\t{:.2f}\t(count={})".format(job, avg, counts[job])


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "mapper"
    fn = mapper if mode == "mapper" else reducer
    for out in fn(sys.stdin):
        print(out)
