"""Validates every ODCS contract of AI Market against the pinned schema (run in CI)."""
import glob, json, os, sys, yaml, jsonschema
root = sys.argv[1] if len(sys.argv) > 1 else "."
odcs = json.load(open(os.path.join(root, "00_policies", "odcs-json-schema-v3.2.0.json")))
files = sorted(glob.glob(os.path.join(root, "10_product", "ai_market", "contracts", "*.odcs.yaml")))
assert files, "no contracts found"
for f in files:
    jsonschema.validate(yaml.safe_load(open(f)), odcs); print("ok", os.path.basename(f))
