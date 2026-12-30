"""Download every enabled source of AI Market into the landing Volume and write its parsed rows.

Each run writes, per source:
  <landing>/<source_name>/<run_date>/data.<format>   the file exactly as downloaded
  <landing>/<source_name>/<run_date>/rows.jsonl      one JSON line per published value (parsers.py)
  <landing>/<source_name>/<run_date>/manifest.json   source, url, licence, citation, extracted_at, http_status,
                                                     bytes, sha256, rows_cnt, ok
The landing Volume is not Bronze: the pipeline applies the quality gate of each source contract.
"""
import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests
import yaml


def run(sources_file, landing, timeout=180):
    sources = yaml.safe_load(Path(sources_file).read_text(encoding="utf-8"))["sources"]
    now = datetime.now(timezone.utc)
    run_date = now.strftime("%Y%m%d")
    failures = 0
    for src in sources:
        name = src["source_name"]
        if not src.get("enabled") or not src.get("url"):
            print(f"skip {name}: disabled or without url")
            continue
        target = Path(landing) / name / run_date
        target.mkdir(parents=True, exist_ok=True)
        status, body, rows, error = None, b"", [], None
        try:
            resp = requests.get(src["url"], timeout=timeout)
            status, body = resp.status_code, resp.content
        except requests.RequestException as exc:
            error = str(exc)
        ok = status == 200 and len(body) > 0
        if ok:
            (target / f"data.{src['format']}").write_bytes(body)
            text = body.decode("utf-8-sig", errors="replace")
            try:
                rows = parsers.parse(src["parser"], text, name, src.get("reference_period"))
            except Exception as exc:  # unreadable file: the run counts as failed, the raw file stays for review
                ok, error = False, f"parse error: {exc}"
        if ok:
            with open(target / "rows.jsonl", "w", encoding="utf-8") as f:
                for r in rows:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")
            ok = len(rows) > 0
        manifest = {
            "source_name": name, "publisher": src["publisher"], "url": src["url"],
            "licence": src["licence"], "citation": src["citation"], "extracted_at": now.isoformat(),
            "http_status": status, "bytes": len(body),
            "sha256": hashlib.sha256(body).hexdigest() if body else None,
            "rows_cnt": len(rows), "ok": ok, "error": error,
        }
        (target / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2))
        print(f"{'ok' if ok else 'FAIL'} {name}: status={status} bytes={len(body)} rows={len(rows)} {error or ''}")
        failures += 0 if ok else 1
    return failures


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sources", required=True)
    ap.add_argument("--landing", required=True, help="/Volumes/<catalog>/<schema>/<volume>")
    ap.add_argument("--code-dir", required=True, help="folder of this file (__file__ is not set in a Databricks task)")
    args = ap.parse_args()
    sys.path.append(args.code_dir)
    import parsers  # noqa: E402
    failed = run(args.sources, args.landing)
    if failed:
        raise RuntimeError(f"{failed} source(s) failed; see the lines marked FAIL above")
    print("All enabled sources downloaded and parsed.")
