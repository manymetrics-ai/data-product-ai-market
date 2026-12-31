"""Load of BDNS grants related to AI (approved by the owner on 30/12/2026, note 03, section 4.14).

The API searches the call (convocatoria) text by phrase; the same keyword rule as PLACSP is then applied to the call
title, so "IA", "IAG" and "LLM" only count in capitals with word boundaries. Each run is a full snapshot (the source
withdraws grants after four years), written to <landing>/bdns_ai_grants/<run_date>/ as rows.jsonl and manifest.json.

Natural persons are dissociated at once (BDNS reuse conditions: personal data only for statistical purposes after
dissociation): their rows keep date, amount, call and administration, but never name or ID.
Cite: "Origen de los datos: Intervención General de la Administración del Estado" and the update date.
"""
import argparse
import hashlib
import json
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

API = "https://www.infosubvenciones.es/bdnstrans/api/concesiones/busqueda"
SEARCH_PHRASES = ["inteligencia artificial", "machine learning", "aprendizaje automático", "aprendizaje profundo",
                  "deep learning", "modelos de lenguaje", "procesamiento del lenguaje natural", "visión artificial",
                  "analítica avanzada", "ia generativa"]
MASKED_ID = re.compile(r"^\*")


def split_beneficiary(text):
    """'B75702589 SANTANA VALLEY CONSULTING, S.L.' -> ('B75702589', 'SANTANA VALLEY CONSULTING, S.L.')."""
    text = (text or "").strip()
    if not text:
        return None, None
    first, _, rest = text.partition(" ")
    return first, rest.strip()


def to_row(c, placsp):
    nif, name = split_beneficiary(c.get("beneficiario"))
    if nif and MASKED_ID.match(nif):
        etype = "natural_person"
    else:
        etype, nif = placsp.entity_type(nif)
    keep = etype in ("company", "association_foundation")
    return {
        "source_name": "bdns_ai_grants",
        "grant_id": str(c.get("id")),
        "grant_code": c.get("codConcesion"),
        "grant_date": c.get("fechaConcesion"),
        "entity_type_code": etype,
        "nif_code": nif if keep else None,
        "beneficiary_name": name if keep else None,
        "instrument_name": (c.get("instrumento") or "").strip(),
        "amount_amt": c.get("importe"),
        "aid_equivalent_amt": c.get("ayudaEquivalente"),
        "call_id": str(c.get("idConvocatoria")),
        "call_code": c.get("numeroConvocatoria"),
        "call_title_name": c.get("convocatoria"),
        "administration_level_code": c.get("nivel1"),
        "administration_name": c.get("nivel2"),
        "granting_body_name": c.get("nivel3"),
        "published_date": c.get("fechaAlta"),
        "matched_terms": placsp.matched_terms(c.get("convocatoria")),
        "rule_version": placsp.RULE_VERSION,
    }


def fetch_all(phrase, page_size=200, pause=1.0):
    page, out = 0, []
    while True:
        r = requests.get(API, params={"page": page, "pageSize": page_size, "descripcion": phrase},
                         headers={"Accept": "application/json"}, timeout=180)
        r.raise_for_status()
        j = r.json()
        out += j.get("content", [])
        if j.get("last", True):
            return out
        page += 1
        time.sleep(pause)   # be gentle with the public API (its terms allow restricting abusive use)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True)
    ap.add_argument("--code-dir", required=True)
    args = ap.parse_args()
    sys.path.append(args.code_dir)
    import placsp  # noqa: E402

    now = datetime.now(timezone.utc)
    out = Path(args.landing) / "bdns_ai_grants" / now.strftime("%Y%m%d")
    out.mkdir(parents=True, exist_ok=True)
    seen, rows, per_phrase, error = set(), [], {}, None
    try:
        for phrase in SEARCH_PHRASES:
            found = fetch_all(phrase)
            per_phrase[phrase] = len(found)
            for c in found:
                if c.get("id") in seen:
                    continue
                seen.add(c.get("id"))
                row = to_row(c, placsp)
                if row["matched_terms"]:
                    rows.append(row)
    except Exception as exc:
        error = str(exc)[:300]
    body = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
    (out / "rows.jsonl").write_text(body + ("\n" if body else ""), encoding="utf-8")
    manifest = {"source_name": "bdns_ai_grants", "url": API, "licence": "Condiciones de reutilización del SNPSAP",
                "citation": "Origen de los datos: Intervención General de la Administración del Estado",
                "extracted_at": now.isoformat(), "http_status": None if error else 200,
                "bytes": len(body.encode()), "sha256": hashlib.sha256(body.encode()).hexdigest(),
                "rows_cnt": len(rows), "per_phrase": per_phrase, "rule_version": placsp.RULE_VERSION,
                "ok": error is None and len(rows) > 0, "error": error}
    (out / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2))
    print(json.dumps({k: manifest[k] for k in ("rows_cnt", "per_phrase", "ok", "error")}, ensure_ascii=False))
    if not manifest["ok"]:
        raise RuntimeError("BDNS load failed; see the manifest")


if __name__ == "__main__":
    main()
