"""Readers of PLACSP (public tenders) and of the AI keyword rule, shared by the ingest and the exploration job.

Rules approved in note 03, section 4.14:
- A tender is AI-related only by keyword (title or summary); CPV 72* is only a flag, never enough on its own.
- "IA", "IAG", "LLM" and "PLN" are matched in capitals with word boundaries; the other terms ignore case.
- Winners: only legal persons keep NIF and name. Natural persons (DNI or NIE) are never written.
"""
import io
import json
import re
import xml.etree.ElementTree as ET
import zipfile

RULE_VERSION = "2026-12-31.1"   # change it whenever the terms change: the months are then processed again
TERMS_ANY_CASE = [
    "inteligencia artificial generativa", "inteligencia artificial", "ia generativa", "machine learning",
    "aprendizaje automático", "aprendizaje automatico", "aprendizaje profundo", "deep learning",
    "modelo de lenguaje", "modelos de lenguaje", "procesamiento del lenguaje natural", "visión artificial",
    "vision artificial", "analítica avanzada", "analitica avanzada",
]
TERMS_CAPITALS = ["IA", "IAG", "LLM"]   # "PLN" removed on 31/12/2026: it only matched file codes
LETTERS = "A-Za-zÁÉÍÓÚÜÑáéíóúüñ"
RE_ANY = re.compile("|".join(re.escape(t) for t in TERMS_ANY_CASE), re.IGNORECASE)
RE_CAPS = re.compile(rf"(?<![{LETTERS}])({'|'.join(TERMS_CAPITALS)})(?![{LETTERS}])")

COMPANY_LETTERS = set("ABCDFUNW")      # companies (decision 30/12/2026)
ASSOCIATION_LETTERS = set("G")         # associations and foundations, kept with their own type
NATURAL_PERSON = re.compile(r"^([0-9]{8}[A-Z]|[XYZ][0-9]{7}[A-Z])$")


def matched_terms(text):
    text = text or ""
    found = {m.group(0).lower() for m in RE_ANY.finditer(text)}
    found |= {m.group(1) for m in RE_CAPS.finditer(text)}
    return sorted(found)


def entity_type(nif):
    nif = (nif or "").strip().upper()
    if nif.startswith("ES") and len(nif) == 11:   # VAT form ES + NIF
        nif = nif[2:]
    if not nif:
        return "unknown", nif
    if NATURAL_PERSON.match(nif):
        return "natural_person", nif
    if nif[0] in COMPANY_LETTERS:
        return "company", nif
    if nif[0] in ASSOCIATION_LETTERS:
        return "association_foundation", nif
    if nif[0] in "PQS":
        return "public_body", nif
    return "other_entity", nif          # E, H, J, R, V...: excluded from the private list


def _local(tag):
    return tag.rsplit("}", 1)[-1]


def _first(el, name):
    for d in el.iter():
        if _local(d.tag) == name and (d.text or "").strip():
            return d.text.strip()
    return None


def _all(el, name):
    return [d.text.strip() for d in el.iter() if _local(d.tag) == name and (d.text or "").strip()]


def _contracting_party(entry):
    for d in entry.iter():
        if _local(d.tag) == "LocatedContractingParty":
            return _first(d, "Name")
    return None


def parse_entry(entry):
    title = _first(entry, "title")
    summary = _first(entry, "summary")
    # Only the title is searched: the summary holds the file code ("Id licitación: CO-IA-21-003", "PLN0398"),
    # which produced false positives in the run of 30/12/2026.
    terms = matched_terms(title)
    cpv = _all(entry, "ItemClassificationCode")
    winners = []
    for tr in [d for d in entry.iter() if _local(d.tag) == "TenderResult"]:
        nif = None
        name = None
        for wp in [d for d in tr.iter() if _local(d.tag) == "WinningParty"]:
            nif = _first(wp, "ID")
            name = _first(wp, "Name")
        amount = None
        for at in [d for d in tr.iter() if _local(d.tag) == "AwardedTenderedProject"]:
            amount = _first(at, "TaxExclusiveAmount")
        etype, clean = entity_type(nif)
        keep = etype in ("company", "association_foundation")
        winners.append({"entity_type_code": etype, "nif_code": clean if keep else None,
                        "winner_name": name if keep else None, "awarded_amt": amount,
                        "result_code": _first(tr, "ResultCode"), "lot_code": _first(tr, "ProcurementProjectLotID")})
    budget = None
    for b in [d for d in entry.iter() if _local(d.tag) == "BudgetAmount"]:
        budget = _first(b, "TaxExclusiveAmount")
        break
    return {
        "entry_id": _first(entry, "id"),
        "updated_at": _first(entry, "updated"),
        "title_name": title,
        "summary_text": (summary or "")[:500],
        "status_code": _first(entry, "ContractFolderStatusCode"),
        "folder_code": _first(entry, "ContractFolderID"),
        "contracting_party_name": _contracting_party(entry),
        "nuts_code": _first(entry, "CountrySubentityCode"),
        "cpv_codes": cpv,
        "it_services_cpv_flag": any(c.startswith("72") for c in cpv),
        "budget_amt": budget,
        "lots_cnt": len([d for d in entry.iter() if _local(d.tag) == "ProcurementProjectLot"]),
        "matched_terms": terms,
        "winners": winners,
    }


def scan_atom(data):
    """Yields every entry of one ATOM file as a dict."""
    for _, el in ET.iterparse(io.BytesIO(data), events=("end",)):
        if _local(el.tag) == "entry":
            yield parse_entry(el)
            el.clear()


def scan_zip(blob):
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        for name in z.namelist():
            if name.endswith(".atom"):
                yield from scan_atom(z.read(name))
