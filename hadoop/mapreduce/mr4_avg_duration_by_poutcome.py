"""MapReduce Job 4: Average contact duration (seconds) per campaign outcome (poutcome)."""
import csv
import sys
from collections import defaultdict


def mapper(lines):
    reader = csv.reader(lines)
    for row in reader:
        if not row or row[0] == "age" or len(row) < 16:
            continue
        poutcome = row[15].strip()
        try:
            duration = float(row[11])
            yield "{}\t{}".format(poutcome, duration)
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
    for poutcome in sorted(totals):
        avg = totals[poutcome] / counts[poutcome]
        yield "{}\t{:.2f}\t(count={})".format(poutcome, avg, counts[poutcome])


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "mapper"
    fn = mapper if mode == "mapper" else reducer
    for out in fn(sys.stdin):
        print(out)
