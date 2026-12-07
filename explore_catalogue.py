"""Inspect the Scryfall bulk catalogue: every dataset, every field."""

import json
import urllib.request

HEADERS = {
    "User-Agent": "mtg-lakehouse/0.1 (+https://github.com/bminor015/mtg-lakehouse)",
    "Accept": "*/*",
}

req = urllib.request.Request("https://api.scryfall.com/bulk-data", headers=HEADERS)
with urllib.request.urlopen(req, timeout=30) as resp:
    catalogue = json.load(resp)

datasets = catalogue["data"]
print(f"{len(datasets)} datasets\n")

for d in datasets:
    size = d.get("compressed_size") or d.get("size")
    size_mb = f"{size / 1e6:8.1f} MB" if size else "       ? MB"
    uri = d.get("jsonl_download_uri") or d.get("download_uri") or "?"
    print(f"{d.get('type', '?'):16} {size_mb}  {uri.rsplit('/', 1)[-1]}")

print("\nfield sets:")
by_fields = {}
for d in datasets:
    by_fields.setdefault(tuple(sorted(d.keys())), []).append(d.get("type", "?"))

for fields, types in by_fields.items():
    print(f"\n  {', '.join(types)}")
    print(f"    {list(fields)}")

print("\nraw tag entries:")
tags = [d for d in datasets if "tag" in d.get("type", "")]
print(json.dumps(tags, indent=2) if tags else "  none in catalogue")