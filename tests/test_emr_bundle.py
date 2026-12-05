import subprocess
import sys
import zipfile

from scripts.package_emr import build


def test_bundle_imports_pipeline_and_reads_sql_from_zip(tmp_path):
    bundle = build(tmp_path)
    names = set(zipfile.ZipFile(bundle).namelist())
    assert {"src/__init__.py", "src/packline/pipeline.py", "src/packline/sql_bundle/silver_events.sql"} <= names

    # Run in a clean interpreter from an empty directory, with only the zip on sys.path,
    # the way EMR Serverless sees --py-files.
    probe = (
        "import sys; sys.path.insert(0, sys.argv[1]);"
        "from src.packline import spark_warehouse as w;"
        "assert w._read_sql('silver_events.sql').lstrip().startswith('WITH ranked');"
        "from src.packline.pipeline import main; print('ok')"
    )
    result = subprocess.run(
        [sys.executable, "-I", "-c", probe, str(bundle)], cwd=tmp_path, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"
    assert (tmp_path / "emr_entrypoint.py").read_text().count("main()") == 1
