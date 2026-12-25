"""Land one Scryfall bulk dataset as gzipped JSONL."""

import hashlib
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

CATALOGUE_URL = "https://api.scryfall.com/bulk-data"
BULK_TYPE = "default_cards"
RAW_DIR = Path("data/raw")
HEADERS = {
    "User-Agent": "mtg-lakehouse/0.1 (+https://github.com/bminor015/mtg-lakehouse)",
    "Accept": "*/*",
}
CHUNK = 1024 * 1024


def get_json(url):
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def main():
    ingested_at = datetime.now(timezone.utc)

    catalogue = get_json(CATALOGUE_URL)
    dataset = next(d for d in catalogue["data"] if d["type"] == BULK_TYPE)

    url = dataset["jsonl_download_uri"]
    filename = url.rsplit("/", 1)[-1]

    # Skip a build that is already landed in any date folder. The manifest is the
    # commit marker, so a file without one is treated as not landed.
    landed = list((RAW_DIR / BULK_TYPE).glob(f"ingest_date=*/{filename}.manifest.json"))
    if landed:
        print(f"skip     {filename} already landed: {landed[0].parent.name}")
        return

    partition = RAW_DIR / BULK_TYPE / f"ingest_date={ingested_at:%Y-%m-%d}"
    partition.mkdir(parents=True, exist_ok=True)
    final = partition / filename
    staging = final.with_name(final.name + ".part")

    print(f"source   {url}")
    print(f"expected {dataset['compressed_size'] / 1e6:.1f} MB")
    print(f"target   {final}\n")

    sha = hashlib.sha256()
    written = 0

    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=120) as resp, staging.open("wb") as out:
        while chunk := resp.read(CHUNK):
            out.write(chunk)
            sha.update(chunk)
            written += len(chunk)
            print(f"\r  {written / 1e6:7.1f} MB", end="", flush=True)
    print()

    # A short read must never land as a good file. Delete the partial file and exit
    # non-zero, so Task Scheduler sees a failure and retries.
    if written != dataset["compressed_size"]:
        staging.unlink()
        raise SystemExit(f"size mismatch: got {written:,} bytes, catalogue says {dataset['compressed_size']:,}")

    staging.replace(final)

    manifest = {
        "bulk_type": dataset["type"],
        "source_id": dataset["id"],
        "source_updated_at": dataset["updated_at"],
        "download_uri": url,
        "filename": filename,
        "ingested_at": ingested_at.isoformat(),
        "bytes_on_disk": written,
        "compressed_size_reported": dataset["compressed_size"],
        "sha256": sha.hexdigest(),
    }
    final.with_name(final.name + ".manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n"
    )

    print(f"\nsha256   {sha.hexdigest()}")
    print(f"bytes    {written:,} (reported {dataset['compressed_size']:,})")


if __name__ == "__main__":
    main()