#!/usr/bin/env bash
set -euo pipefail
cd /home/khoi25/DE/project2

# Run with resume + 404 rescue, and a pidfile under /tmp (writable by normal user)
exec /usr/bin/python3 -u src/tiki_fetch.py \
  --ids data/interim/product_ids.txt \
  --outdir data/out \
  --logdir logs \
  --batch-size 1000 \
  --concurrency 60 \
  --rescue-404 \
  --resume \
  --pidfile /tmp/tiki_fetch.pid
