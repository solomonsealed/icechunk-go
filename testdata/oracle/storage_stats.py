"""Record icechunk-python's Repository.chunk_storage_stats for every fixture.

internal/conformance (TestPythonChunkStorageStats) requires the same numbers
from Repository.ChunkStorageStats. Run from the module root with the
environment of testdata/requirements.txt:

    python testdata/oracle/storage_stats.py              # writes testdata/oracle/chunk_storage_stats.json
    python testdata/oracle/storage_stats.py --out FILE

For each fixture the file holds native_bytes, virtual_bytes and
inlined_bytes, or "error:<exception class>" when upstream fails.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import icechunk as ic

sys.dont_write_bytecode = True  # no __pycache__ for oracle.py in the checkout
from oracle import FIXTURES, ROOT, outcome  # noqa: E402


def stats(rel: str) -> dict:
    repo = ic.Repository.open(ic.local_filesystem_storage(str(ROOT / rel)))
    s = repo.chunk_storage_stats()
    return {"native_bytes": s.native_bytes, "virtual_bytes": s.virtual_bytes, "inlined_bytes": s.inlined_bytes}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--out", type=Path, default=ROOT / "testdata" / "oracle" / "chunk_storage_stats.json")
    args = p.parse_args()
    doc = {"_meta": {"icechunk": ic.__version__}}
    for name, (rel, _) in FIXTURES.items():
        doc[name] = {"path": rel, "stats": outcome(lambda: stats(rel))}
    args.out.write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
    print(f"wrote {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
