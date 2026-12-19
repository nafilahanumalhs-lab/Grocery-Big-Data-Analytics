#!/usr/bin/env python
import sys
import csv

reader = csv.reader(sys.stdin)

for row in reader:
    if not row or len(row) < 5:
        continue

    if row[0] == "SalesID":
        continue

    try:
        product_id = row[3].strip()
        quantity = int(row[4])

        if product_id:
            sys.stdout.write("%s\t%d\n" % (product_id, quantity))

    except (ValueError, IndexError):
        continue
