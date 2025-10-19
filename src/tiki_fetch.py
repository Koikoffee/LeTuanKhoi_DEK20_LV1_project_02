#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tiki product fetcher (error logging + 404 rescue + resume + pidfile + run timing)

- Async HTTP/2 with httpx for throughput
- Retries with exponential backoff + jitter
- Extract selected fields and normalize `description`
- Write JSON array files in batches (default 1000 records/file)
- Optional sharding for multi-process runs
- Log per-ID failures (404, 429/5xx, max_retries, exceptions) + summary JSON
- NEW:
  * --rescue-404: try resolve 404 by following p{id}.html redirect to new id
  * --fallback-html: if API 404 but HTML page is available, parse JSON-LD as minimal record
  * --resume: skip IDs already saved in outdir (scan products_batch_*.json)
  * --pidfile: ensure single instance using a pid lock file
  * run timing (started_at, finished_at, duration) + run_history CSV
"""

from __future__ import annotations
import argparse
import asyncio
import atexit
import csv
import json
import os
import random
import re
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx
from bs4 import BeautifulSoup
from tqdm.asyncio import tqdm_asyncio

API_TEMPLATE = "https://api.tiki.vn/product-detail/api/v1/products/{id}"

# ---------- I/O helpers ----------
def load_ids(path: Path) -> List[int]:
    """Read product IDs from a text file; keep order; de-duplicate."""
    ids: List[int] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            s = line.strip()
            if not s:
                continue
            m = re.search(r"(\d+)", s)
            if m:
                ids.append(int(m.group(1)))
    seen = set()
    ordered: List[int] = []
    for pid in ids:
        if pid not in seen:
            seen.add(pid)
            ordered.append(pid)
    return ordered

def load_done_ids_from_outdir(outdir: Path) -> set[int]:
    """Scan products_batch_*.json in outdir and collect finished IDs (including resolved_from_id)."""
    done: set[int] = set()
    if not outdir.exists():
        return done
    for p in outdir.glob("products_batch_*.json"):
        try:
            with p.open("r", encoding="utf-8") as f:
                arr = json.load(f)
            for rec in arr:
                rid = rec.get("id")
                if isinstance(rid, int):
                    done.add(rid)
                rf = rec.get("resolved_from_id")
                if rf is not None:
                    try:
                        done.add(int(rf))
                    except Exception:
                        pass
        except Exception:
            # Skip broken files silently
            continue
    return done

def ensure_singleton(pidfile: Optional[Path]):
    """Prevent multiple instances using a PID lock file."""
    if not pidfile:
        return
    if pidfile.exists():
        try:
            old = int(pidfile.read_text().strip())
            os.kill(old, 0)  # raises if not running
            print(f"Another instance is running (PID {old}). Exiting.", file=sys.stderr)
            sys.exit(1)
        except Exception:
            try:
                pidfile.unlink()
            except Exception:
                pass
    pidfile.parent.mkdir(parents=True, exist_ok=True)
    pidfile.write_text(str(os.getpid()))

    def _cleanup(*_):
        try:
            pidfile.unlink()
        except Exception:
            pass
    atexit.register(_cleanup)
    signal.signal(signal.SIGTERM, lambda *_: (_cleanup(), sys.exit(0)))
    signal.signal(signal.SIGINT,  lambda *_: (_cleanup(), sys.exit(0)))

# ---------- description & images ----------
def normalize_description(html: Optional[str], parser: str = "lxml") -> str:
    if not html:
        return ""
    chosen = parser if parser in ("lxml", "html.parser") else "html.parser"
    try:
        soup = BeautifulSoup(html, chosen)
    except Exception:
        soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style"]):
        tag.decompose()
    for li in soup.find_all("li"):
        text = li.get_text(" ", strip=True)
        li.replace_with(soup.new_string(f"- {text}\n"))
    for br in soup.find_all("br"):
        br.replace_with("\n")
    for p in soup.find_all("p"):
        txt = p.get_text(" ", strip=True)
        p.replace_with(soup.new_string(txt + "\n"))
    text = soup.get_text(" ", strip=True)
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    text = re.sub(r"[ \t]{2,}", " ", text)
    return text.strip()

def extract_images(product: Dict[str, Any]) -> List[str]:
    out: List[str] = []
    for im in product.get("images") or []:
        url = (
            im.get("large_url")
            or im.get("base_url")
            or im.get("thumbnail_url")
            or im.get("medium_url")
            or im.get("small_url")
        )
        if url:
            out.append(url)
    if not out and product.get("thumbnail_url"):
        out.append(product["thumbnail_url"])
    return out

def select_fields(
    product: Dict[str, Any],
    raw_description: bool = False,
    parser: str = "lxml",
) -> Dict[str, Any]:
    desc = product.get("description")
    return {
        "id": product.get("id"),
        "name": product.get("name") or "",
        "url_key": product.get("url_key") or "",
        "price": product.get("price")
        or product.get("list_price")
        or product.get("original_price"),
        "description": (desc or "") if raw_description else normalize_description(desc, parser=parser),
        "images": extract_images(product),
    }

# ---------- result struct ----------
@dataclass
class FetchResult:
    pid: int
    ok: bool
    http_status: Optional[int]          # 200, 404, 429, 5xx, etc.; None if not available
    error: Optional[str]                # "not_found", "max_retries", "exception", etc.
    data: Optional[Dict[str, Any]]      # populated only when ok=True

# ---------- 404 rescue helpers ----------
async def try_rescue_html_redirect(client: httpx.AsyncClient, pid: int, timeout: float = 10.0) -> Optional[int]:
    """Open p{pid}.html with redirects. If final URL is p<newid>.html, return newid."""
    try:
        r = await client.get(f"https://tiki.vn/p{pid}.html", follow_redirects=True, timeout=timeout)
        if r.status_code != 200:
            return None
        m = re.search(r"p(\d+)\.html", str(r.url))
        if m:
            new_id = int(m.group(1))
            if new_id != pid:
                return new_id
        return None
    except Exception:
        return None

def parse_html_fallback(html: str) -> Optional[Dict[str, Any]]:
    """Parse minimal product fields from HTML via JSON-LD when API 404 but page still exists."""
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:
        soup = BeautifulSoup(html, "html.parser")
    ld = soup.find("script", type="application/ld+json")
    if not ld or not ld.string:
        return None
    try:
        j = json.loads(ld.string)
    except Exception:
        return None

    images = j.get("image")
    if isinstance(images, str):
        images = [images]
    elif not isinstance(images, list):
        images = []

    return {
        "id": None,  # unknown from HTML only
        "name": j.get("name") or "",
        "url_key": "",
        "price": (j.get("offers") or {}).get("price"),
        "description": normalize_description(j.get("description") or "", parser="html.parser"),
        "images": images,
    }

# ---------- HTTP fetch ----------
async def fetch_one(
    client: httpx.AsyncClient,
    pid: int,
    retries: int = 5,
    timeout: float = 15.0,
    raw_description: bool = False,
    parser: str = "lxml",
    rescue_404: bool = False,
    fallback_html: bool = False,
) -> FetchResult:
    url = API_TEMPLATE.format(id=pid)
    attempt = 0
    last_status: Optional[int] = None
    last_error: Optional[str] = None

    while True:
        try:
            resp = await client.get(url, timeout=timeout)
            last_status = resp.status_code

            # --- Permanent client errors (404 handled with rescue below) ---
            if resp.status_code == 404:
                if rescue_404:
                    new_id = await try_rescue_html_redirect(client, pid, timeout=min(timeout, 10.0))
                    if new_id:
                        resp2 = await client.get(API_TEMPLATE.format(id=new_id), timeout=timeout)
                        if resp2.status_code == 200:
                            data2 = resp2.json()
                            rec = select_fields(data2, raw_description=raw_description, parser=parser)
                            rec["resolved_from_id"] = pid
                            rec["resolved_to_id"] = new_id
                            rec["via"] = "redirect"
                            return FetchResult(pid=pid, ok=True, http_status=200, error=None, data=rec)
                if fallback_html:
                    rhtml = await client.get(f"https://tiki.vn/p{pid}.html", follow_redirects=True, timeout=min(timeout, 10.0))
                    if rhtml.status_code == 200:
                        rec = parse_html_fallback(rhtml.text)
                        if rec:
                            rec["resolved_from_id"] = pid
                            rec["via"] = "html_fallback"
                            # set id to original so downstream stays consistent
                            rec["id"] = pid
                            return FetchResult(pid=pid, ok=True, http_status=200, error=None, data=rec)
                return FetchResult(pid, False, 404, "not_found", None)

            # --- Transient errors: retry ---
            if resp.status_code in (408, 429, 500, 502, 503, 504):
                last_error = f"http_{resp.status_code}"
                raise httpx.HTTPError(last_error)

            resp.raise_for_status()

            data = resp.json()
            return FetchResult(
                pid=pid,
                ok=True,
                http_status=resp.status_code,
                error=None,
                data=select_fields(data, raw_description=raw_description, parser=parser),
            )

        except Exception as e:
            attempt += 1
            last_error = last_error or f"exception:{type(e).__name__}"
            if attempt > retries:
                return FetchResult(pid, False, last_status, "max_retries" if last_status else last_error, None)
            backoff = min(30.0, (2 ** attempt) + random.random())
            await asyncio.sleep(backoff)

async def worker(pid: int, client: httpx.AsyncClient, sem: asyncio.Semaphore, cfg) -> FetchResult:
    async with sem:
        return await fetch_one(
            client,
            pid,
            retries=cfg.retries,
            timeout=cfg.timeout,
            raw_description=cfg.raw_description,
            parser=cfg.parser,
            rescue_404=cfg.rescue_404,
            fallback_html=cfg.fallback_html,
        )

# ---------- batching & sharding ----------
def shard_filter(all_ids: List[int], num_shards: int, shard_index: int) -> List[int]:
    if num_shards <= 1:
        return all_ids
    return [pid for pid in all_ids if (pid % num_shards) == shard_index]

def write_batch_json(outdir: Path, batch_idx: int, items: List[Dict[str, Any]]) -> Path:
    outdir.mkdir(parents=True, exist_ok=True)
    fname = f"products_batch_{batch_idx:05d}.json"
    target = outdir / fname
    tmp = outdir / (fname + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(items, f, ensure_ascii=False)
    tmp.replace(target)
    return target

def write_errors_csv(path: Path, rows: List[Tuple[int, Optional[int], str]]):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["pid", "http_status", "error"])
        for pid, status, err in rows:
            w.writerow([pid, status if status is not None else "", err])

def append_run_history(logdir: Path, shard_index: int, summary: Dict[str, Any]) -> None:
    """Append one row to run_history_shard{idx}.csv with key metrics and timing."""
    path = logdir / f"run_history_shard{shard_index}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    newfile = not path.exists()
    with path.open("a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if newfile:
            w.writerow([
                "started_at","finished_at","duration_seconds",
                "input_ids","success","not_found_404","http_429","http_5xx_408_504",
                "max_retries_or_exception","rescued_redirect","rescued_fallback_html",
                "batches_written","shard_index","num_shards","concurrency","batch_size"
            ])
        w.writerow([
            summary.get("started_at"), summary.get("finished_at"),
            summary.get("duration_seconds"),
            summary.get("input_ids"), summary.get("success"),
            summary.get("not_found_404"), summary.get("http_429"),
            summary.get("http_5xx_408_504"), summary.get("max_retries_or_exception"),
            summary.get("rescued_redirect"), summary.get("rescued_fallback_html"),
            summary.get("batches_written"), summary.get("shard_index"),
            summary.get("num_shards"), summary.get("concurrency"),
            summary.get("batch_size"),
        ])

# ---------- main ----------
async def main():
    p = argparse.ArgumentParser()
    p.add_argument("--ids", type=Path, required=True, help="Path to product_ids.txt")
    p.add_argument("--outdir", type=Path, default=Path("data/out"), help="Output directory")
    p.add_argument("--logdir", type=Path, default=Path("logs"), help="Directory for error/summary logs")
    p.add_argument("--batch-size", type=int, default=1000)
    p.add_argument("--concurrency", type=int, default=80)
    p.add_argument("--retries", type=int, default=5)
    p.add_argument("--timeout", type=float, default=15.0)
    p.add_argument("--num-shards", type=int, default=1, help="Split workload across N processes")
    p.add_argument("--shard-index", type=int, default=0, help="Index within shards (0..N-1)")
    p.add_argument("--raw-description", action="store_true", help="Keep original HTML description")
    p.add_argument("--parser", choices=["lxml", "html.parser"], default="lxml", help="HTML parser for description")
    p.add_argument("--user-agent", default="Mozilla/5.0 (compatible; TikiFetcher/1.0)")
    # NEW flags
    p.add_argument("--rescue-404", action="store_true", help="Try to resolve 404 by following p{id}.html redirects")
    p.add_argument("--fallback-html", action="store_true", help="If API 404 but HTML page exists, parse JSON-LD as fallback")
    p.add_argument("--resume", action="store_true", help="Skip IDs already saved in outdir (scan products_batch_*.json)")
    p.add_argument("--pidfile", type=Path, default=None, help="PID file path to ensure single instance")
    args = p.parse_args()

    # timing start
    start_ts = time.time()
    started_at = datetime.now(timezone.utc).isoformat()

    # single instance guard
    ensure_singleton(args.pidfile)

    ids = load_ids(args.ids)
    ids = shard_filter(ids, args.num_shards, args.shard_index)
    if not ids:
        print("No IDs after sharding/filtering.", file=sys.stderr)
        return

    # optional resume by scanning outdir for already written IDs
    if args.resume:
        done = load_done_ids_from_outdir(args.outdir)
        before = len(ids)
        ids = [pid for pid in ids if pid not in done]
        print(f"[RESUME] skipped {before - len(ids)} IDs already present in {args.outdir}; remaining {len(ids)}", flush=True)

    limits = httpx.Limits(
        max_connections=max(10, args.concurrency * 2),
        max_keepalive_connections=args.concurrency,
    )
    headers = {
        "User-Agent": args.user_agent,
        "Accept": "application/json, text/plain, */*",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
    }

    sem = asyncio.Semaphore(args.concurrency)

    async with httpx.AsyncClient(http2=True, headers=headers, limits=limits, timeout=args.timeout) as client:
        batch: List[Dict[str, Any]] = []
        batch_idx = 0

        # collectors
        error_rows: List[Tuple[int, Optional[int], str]] = []  # (pid, http_status, error)
        rescued_rows: List[Tuple[int, int]] = []               # (old_id, new_id) for redirect rescue
        summary: Dict[str, Any] = {
            "input_ids": len(ids),
            "success": 0,
            "not_found_404": 0,
            "http_429": 0,
            "http_5xx_408_504": 0,
            "max_retries_or_exception": 0,
            "rescued_redirect": 0,
            "rescued_fallback_html": 0,
            "batches_written": 0,
            "batch_size": args.batch_size,
            "concurrency": args.concurrency,
            "retries": args.retries,
            "timeout": args.timeout,
            "num_shards": args.num_shards,
            "shard_index": args.shard_index,
            "rescue_404": args.rescue_404,
            "fallback_html": args.fallback_html,
            "resume": args.resume,
            "pidfile": str(args.pidfile) if args.pidfile else None,
            "started_at": started_at,
        }

        step = args.concurrency * 10
        for start in range(0, len(ids), step):
            chunk_ids = ids[start : start + step]
            tasks = [worker(pid, client, sem, args) for pid in chunk_ids]
            results = await tqdm_asyncio.gather(*tasks, desc=f"Chunk {start//max(step,1)+1}", ncols=100)
            for res in results:
                if res.ok:
                    summary["success"] += 1
                    if res.data:
                        via = res.data.get("via")
                        if via == "redirect" and "resolved_to_id" in res.data and "resolved_from_id" in res.data:
                            summary["rescued_redirect"] += 1
                            rescued_rows.append((int(res.data["resolved_from_id"]), int(res.data["resolved_to_id"])))
                        elif via == "html_fallback":
                            summary["rescued_fallback_html"] += 1
                        batch.append(res.data)
                        if len(batch) >= args.batch_size:
                            write_batch_json(args.outdir, batch_idx, batch)
                            batch_idx += 1
                            summary["batches_written"] = batch_idx
                            batch = []
                else:
                    if res.http_status == 404:
                        summary["not_found_404"] += 1
                    elif res.http_status == 429:
                        summary["http_429"] += 1
                    elif res.http_status in (408, 500, 502, 503, 504):
                        summary["http_5xx_408_504"] += 1
                    else:
                        summary["max_retries_or_exception"] += 1
                    error_rows.append((res.pid, res.http_status, res.error or "unknown"))

        if batch:
            write_batch_json(args.outdir, batch_idx, batch)
            batch_idx += 1
            summary["batches_written"] = batch_idx

    # timing end
    finished_at = datetime.now(timezone.utc).isoformat()
    duration_s = int(time.time() - start_ts)
    summary.update({
        "finished_at": finished_at,
        "duration_seconds": duration_s,
        "duration_hms": time.strftime("%H:%M:%S", time.gmtime(duration_s)),
    })
    print(f"[DURATION] {summary['duration_hms']} ({summary['duration_seconds']}s)")

    # write error CSV + summary JSON + rescued mapping
    args.logdir.mkdir(parents=True, exist_ok=True)
    err_csv = args.logdir / f"fetch_errors_shard{args.shard_index}.csv"
    write_errors_csv(err_csv, error_rows)

    if rescued_rows:
        with (args.logdir / f"rescued_ids_shard{args.shard_index}.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["old_id", "new_id"])
            w.writerows(rescued_rows)

    with (args.logdir / f"fetch_summary_shard{args.shard_index}.json").open("w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)

    # append to run history CSV
    append_run_history(args.logdir, args.shard_index, summary)

    print(f"[SUMMARY] {summary}")
    print(f"[ERROR CSV] {err_csv}")

if __name__ == "__main__":
    asyncio.run(main())

