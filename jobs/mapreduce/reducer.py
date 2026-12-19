#!/usr/bin/env python
import sys

current_product = None
total_quantity = 0

for line in sys.stdin:
    line = line.strip()

    if not line:
        continue

    try:
        product_id, quantity = line.split("\t", 1)
        quantity = int(quantity)

    except ValueError:
        continue

    if current_product == product_id:
        total_quantity += quantity

    else:
        if current_product is not None:
            sys.stdout.write(
                "%s\t%d\n" % (current_product, total_quantity)
            )

        current_product = product_id
        total_quantity = quantity

if current_product is not None:
    sys.stdout.write(
        "%s\t%d\n" % (current_product, total_quantity)
    )
