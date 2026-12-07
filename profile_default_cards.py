"""Profile the landed bulk file."""

import gzip
import json
from collections import Counter
from pathlib import Path

RAW = Path("data/raw/default_cards")
path = max(RAW.rglob("*.jsonl.gz"), key=lambda p: p.stat().st_mtime)
print(f"reading {path}\n")

records = 0
layouts = Counter()
null_oracle = Counter()
faces_by_layout = Counter()
null_illustration = 0
oracle_ids = set()
price_keys = Counter()
field_counts = Counter()

with gzip.open(path, "rt", encoding="utf-8") as f:
    for line in f:
        card = json.loads(line)
        records += 1
        layout = card.get("layout", "?")
        layouts[layout] += 1
        field_counts.update(card.keys())

        if card.get("oracle_id") is None:
            null_oracle[layout] += 1
        else:
            oracle_ids.add(card["oracle_id"])

        if card.get("illustration_id") is None:
            null_illustration += 1

        if "card_faces" in card:
            faces_by_layout[layout] += 1

        price_keys.update(
            k for k, v in (card.get("prices") or {}).items() if v is not None
        )

print(f"records          {records:,}")
print(f"distinct oracle  {len(oracle_ids):,}")
print(f"fan-out          {records / len(oracle_ids):.2f} printings per oracle id")
print(f"null oracle_id   {sum(null_oracle.values()):,}")
print(f"null illust_id   {null_illustration:,}")

print("\nlayouts:")
for layout, n in layouts.most_common():
    faces = faces_by_layout.get(layout, 0)
    nulls = null_oracle.get(layout, 0)
    print(f"  {layout:22} {n:7,}  faces={faces:<7,} null_oracle={nulls:,}")

print("\nprice keys with at least one non-null value:")
for k, n in price_keys.most_common():
    print(f"  {k:12} {n:7,}  ({n / records:.1%})")

print("\noptional fields (present on fewer than all records):")
optional = [(k, n) for k, n in field_counts.items() if n < records]
for k, n in sorted(optional, key=lambda x: -x[1]):
    print(f"  {k:28} {n:7,}  ({n / records:.1%})")