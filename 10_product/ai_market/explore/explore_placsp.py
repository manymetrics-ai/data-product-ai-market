"""One-off exploration job of PLACSP (not part of the product). Downloads the monthly ZIP files of a year, keeps the
AI-related tenders by keyword and writes, to <landing>/explore_placsp/<run_date>/:
  ai_tenders.jsonl   one line per AI-related tender (legal persons only among winners)
  stats.json         files read, tenders read, AI-related tenders, by month and by term, and the URL tried for each month
"""
import argparse
import json
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import requests

BASE = "https://contrataciondelsectorpublico.gob.es/sindicacion/sindicacion_643/licitacionesPerfilesContratanteCompleto3_{}.zip"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True)
    ap.add_argument("--code-dir", required=True, help="folder of ingest/placsp.py")
    ap.add_argument("--year", default="2026")
    ap.add_argument("--months", default="01,02,03,04,05,06,07,08,09,10,11")
    args = ap.parse_args()
    sys.path.append(args.code_dir)
    import placsp  # noqa: E402

    out = Path(args.landing) / "explore_placsp" / datetime.now(timezone.utc).strftime("%Y%m%d")
    out.mkdir(parents=True, exist_ok=True)
    stats = {"year": args.year, "months": {}, "terms": Counter(), "tenders_read": 0, "ai_tenders": 0,
             "ai_with_cpv72": 0, "winner_types": Counter()}
    with open(out / "ai_tenders.jsonl", "w", encoding="utf-8") as f:
        for m in args.months.split(","):
            url = BASE.format(f"{args.year}{m}")
            month = {"url": url}
            try:
                r = requests.get(url, timeout=600)
                month["http_status"] = r.status_code
                month["bytes"] = len(r.content)
                if r.status_code != 200:
                    stats["months"][m] = month
                    print(f"FAIL {m}: {r.status_code}")
                    continue
                read = ai = 0
                for t in placsp.scan_zip(r.content):
                    read += 1
                    if t["matched_terms"]:
                        ai += 1
                        t["month_code"] = f"{args.year}-{m}"
                        stats["terms"].update(t["matched_terms"])
                        stats["ai_with_cpv72"] += int(t["it_services_cpv_flag"])
                        stats["winner_types"].update(w["entity_type_code"] for w in t["winners"])
                        f.write(json.dumps(t, ensure_ascii=False) + "\n")
                month.update({"tenders_read": read, "ai_tenders": ai})
                stats["tenders_read"] += read
                stats["ai_tenders"] += ai
                print(f"ok {m}: bytes={month['bytes']} tenders={read} ai={ai}")
            except Exception as exc:  # report and continue with the next month
                month["error"] = str(exc)[:300]
                print(f"ERROR {m}: {exc}")
            stats["months"][m] = month
    stats["terms"] = dict(stats["terms"])
    stats["winner_types"] = dict(stats["winner_types"])
    (out / "stats.json").write_text(json.dumps(stats, ensure_ascii=False, indent=2))
    print(json.dumps({k: stats[k] for k in ("tenders_read", "ai_tenders", "ai_with_cpv72", "terms", "winner_types")}, ensure_ascii=False))
    print(f"written to {out}")


if __name__ == "__main__":
    main()
