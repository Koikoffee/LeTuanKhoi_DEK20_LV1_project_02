#!/usr/bin/env python3
# Reads Excel "products-0-200000.xlsx" and extracts product IDs into a deduplicated list.
import re
from pathlib import Path
import argparse
import pandas as pd

def extract_ids_from_cell(s: str):
    s = str(s)
    ids = []
    # patterns: .../products/138083218, ...p138083218.html, or bare numbers
    for pat in [
        r'products/(\d+)',
        r'p(\d+)\.html',
        r'\b(\d{6,})\b',   # bare long numbers
    ]:
        m = re.findall(pat, s)
        ids.extend(m)
    return [int(x) for x in ids]

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--infile", type=Path, default=Path("data/raw/products-0-200000.xlsx"))
    ap.add_argument("--outfile", type=Path, default=Path("data/interim/product_ids.txt"))
    ap.add_argument("--dups-outfile", type=Path, default=Path("logs/duplicate_ids.txt"))
    args = ap.parse_args()

    df = pd.read_excel(args.infile, engine="openpyxl")
    found = []
    for col in df.columns:
        for v in df[col].astype(str).tolist():
            found.extend(extract_ids_from_cell(v))

    seen = set()
    ordered = []
    dups = []  # << store duplicates for logging
    for x in found:
        if x in seen:
            dups.append(x)
        else:
            seen.add(x)
            ordered.append(x)

    # outputs
    args.outfile.parent.mkdir(parents=True, exist_ok=True)
    args.dups_outfile.parent.mkdir(parents=True, exist_ok=True)

    with args.outfile.open("w", encoding="utf-8") as f:
        for pid in ordered:
            f.write(f"{pid}\n")

    # write duplicates log (one id per line; can repeat to show frequency)
    with args.dups_outfile.open("w", encoding="utf-8") as f:
        for pid in dups:
            f.write(f"{pid}\n")

    print(f"Extracted {len(ordered)} unique ids -> {args.outfile}")
    print(f"Found {len(dups)} duplicate occurrences -> {args.dups_outfile}")

if __name__ == "__main__":
    main()

