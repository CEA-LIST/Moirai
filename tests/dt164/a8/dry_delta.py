#!/usr/bin/env python3
"""DT.164a8: the change one Compose configuration makes to another, as path -> value.

    dry_delta.py <base.json> <variant.json>

Prints one canonical JSON object {"added": {...}, "removed": {...}, "changed": {...}} over the
flattened paths of `docker compose config --format json` output (lists by index), so the delta
a governed `config up` adds to the ungoverned one can be compared between two trees.
"""
import json
import sys


def flat(value, path="", out=None):
    out = {} if out is None else out
    if isinstance(value, dict):
        for k, v in value.items():
            flat(v, f"{path}.{k}" if path else k, out)
    elif isinstance(value, list):
        for i, v in enumerate(value):
            flat(v, f"{path}[{i}]", out)
    else:
        out[path] = value
    return out


with open(sys.argv[1]) as f:
    base = flat(json.load(f))
with open(sys.argv[2]) as f:
    variant = flat(json.load(f))
delta = {
    "added": {k: variant[k] for k in variant if k not in base},
    "removed": {k: base[k] for k in base if k not in variant},
    "changed": {k: [base[k], variant[k]] for k in base if k in variant and base[k] != variant[k]},
}
print(json.dumps(delta, sort_keys=True))
