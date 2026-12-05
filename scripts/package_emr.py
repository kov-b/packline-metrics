"""Build the EMR Serverless code bundle: dist/packline_code.zip and dist/emr_entrypoint.py.

The zip goes on --py-files. It holds the ``src`` package plus the Spark SQL files
under ``src/packline/sql_bundle/``, where ``_read_sql`` finds them with pkgutil
when the repository layout is not on disk.
"""

from __future__ import annotations

import shutil
import sys
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DIST = ROOT / "dist"

ENTRYPOINT = '''"""EMR Serverless entry point for the Packline pipeline."""
import os
import sys

os.environ.setdefault("PACKLINE_SPARK_MASTER", "cluster")

from src.packline.pipeline import main  # noqa: E402  (zip is on sys.path via --py-files)

sys.exit(main())
'''


def build(dist: Path = DIST) -> Path:
    dist.mkdir(parents=True, exist_ok=True)
    bundle = dist / "packline_code.zip"
    with zipfile.ZipFile(bundle, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("src/__init__.py", "")
        for path in sorted((ROOT / "src" / "packline").glob("*.py")):
            archive.write(path, f"src/packline/{path.name}")
        for path in sorted((ROOT / "sql" / "spark").glob("*.sql")):
            archive.write(path, f"src/packline/sql_bundle/{path.name}")
    (dist / "emr_entrypoint.py").write_text(ENTRYPOINT, encoding="utf-8")
    return bundle


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else DIST
    if target.exists() and target == DIST:
        shutil.rmtree(target)
    print(build(target))
