"""Monthly load of PLACSP (approved by the owner on 31/12/2026, note 03, section 4.14).

Each run processes every month from --start up to the previous month that is not yet processed with the current
keyword rule (placsp.RULE_VERSION). The first run therefore loads the whole year (about 2 hours); later runs only
the previous month (about 12 minutes). For each month it writes, to <landing>/placsp_ai/<YYYYMM>/:
  rows.jsonl     one line per AI-related tender version (title search; winners: legal persons only)
  manifest.json  url, http status, bytes, sha256 of the ZIP, tenders read, AI rows, rule version and terms, ok
The ZIP is never stored. Month folders are the history of the source and are not removed by housekeeping
(it only handles folders named by run date).
"""
import argparse
import hashlib
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import requests

BASE = "https://contrataciondelsectorpublico.gob.es/sindicacion/sindicacion_643/licitacionesPerfilesContratanteCompleto3_{}.zip"


def months_to_process(start, today, done):
    """start 'YYYY-MM'; done: {YYYYMM: rule_version}. Returns YYYYMM up to the previous month not done with the rule."""
    y, m = int(start[:4]), int(start[5:7])
    last = (today.year, today.month - 1) if today.month > 1 else (today.year - 1, 12)
    out = []
    while (y, m) <= last:
        out.append(f"{y}{m:02d}")
        y, m = (y, m + 1) if m < 12 else (y + 1, 1)
    return [k for k in out if done.get(k) != placsp.RULE_VERSION]


def done_months(root):
    done = {}
    for mf in root.glob("*/manifest.json"):
        try:
            m = json.loads(mf.read_text())
            if m.get("ok"):
                done[mf.parent.name] = m.get("rule_version")
        except Exception:
            pass
    return done


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True)
    ap.add_argument("--code-dir", required=True)
    ap.add_argument("--start", default="2026-01")
    args = ap.parse_args()
    sys.path.append(args.code_dir)
    global placsp
    import placsp  # noqa: E402

    root = Path(args.landing) / "placsp_ai"
    root.mkdir(parents=True, exist_ok=True)
    todo = months_to_process(args.start, date.today(), done_months(root))
    print(f"months to process: {todo or 'none'} (rule {placsp.RULE_VERSION})")
    failures = 0
    for ym in todo:
        url = BASE.format(ym)
        out = root / ym
        out.mkdir(exist_ok=True)
        manifest = {"source_name": "placsp_ai", "month_code": f"{ym[:4]}-{ym[4:]}", "url": url,
                    "licence": "Reutilización de la información del sector público (Ley 37/2007)",
                    "citation": "Fuente: Plataforma de Contratación del Sector Público",
                    "extracted_at": datetime.now(timezone.utc).isoformat(),
                    "rule_version": placsp.RULE_VERSION,
                    "terms": placsp.TERMS_ANY_CASE + placsp.TERMS_CAPITALS, "ok": False}
        try:
            r = requests.get(url, timeout=900)
            manifest.update({"http_status": r.status_code, "bytes": len(r.content),
                             "sha256": hashlib.sha256(r.content).hexdigest()})
            if r.status_code == 200:
                read = ai = 0
                with open(out / "rows.jsonl", "w", encoding="utf-8") as f:
                    for t in placsp.scan_zip(r.content):
                        read += 1
                        if t["matched_terms"]:
                            ai += 1
                            t["month_code"] = manifest["month_code"]
                            t["rule_version"] = placsp.RULE_VERSION
                            f.write(json.dumps(t, ensure_ascii=False) + "\n")
                manifest.update({"tenders_read": read, "ai_rows": ai, "ok": read > 0})
        except Exception as exc:
            manifest["error"] = str(exc)[:300]
        (out / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2))
        print(f"{'ok' if manifest['ok'] else 'FAIL'} {ym}: bytes={manifest.get('bytes')} "
              f"tenders={manifest.get('tenders_read')} ai={manifest.get('ai_rows')} {manifest.get('error', '')}")
        failures += 0 if manifest["ok"] else 1
    if failures:
        raise RuntimeError(f"{failures} month(s) failed; see the lines marked FAIL above")


if __name__ == "__main__":
    main()
