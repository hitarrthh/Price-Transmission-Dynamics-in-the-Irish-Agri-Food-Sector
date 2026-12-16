import os
import subprocess
import sys
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
PIPELINES = ROOT / "Pipelines"
SQL_DIR = ROOT / "Sql_scripts"
load_dotenv(ROOT / ".env")

NOTEBOOK_RUNNER = (
    "import json, sys\n"
    "space = {}\n"
    "for cell in json.load(open(sys.argv[1], encoding='utf-8'))['cells']:\n"
    "    if cell['cell_type'] == 'code':\n"
    "        exec(''.join(cell['source']), space)\n"
)

def connect(database):
    return psycopg2.connect(
        host=os.getenv("PG_HOST"), port=os.getenv("PG_PORT"), dbname=database,
        user=os.getenv("PG_USER"), password=os.getenv("PG_PASSWORD"),
    )


def read_sql(name):
    path = next(SQL_DIR.rglob(name), None)
    if path is None:
        sys.exit(f"SQL script not found in {SQL_DIR}: {name}")
    return path.read_text(encoding="utf-8")


def create_database():
    conn = connect("postgres")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s",
                    (os.getenv("PG_DB"),))
        if cur.fetchone() is None:
            cur.execute(read_sql("eurostat_database.sql"))
    conn.close()


def run_sql(*names, before=""):
    conn = connect(os.getenv("PG_DB"))
    with conn, conn.cursor() as cur:
        if before:
            cur.execute(before)
        for name in names:
            print(f"Running {name}")
            cur.execute(read_sql(name))
    conn.close()


def run_step(folder, script, cwd, hide=None, quiet=False):
    path = PIPELINES / folder / script
    print(f"\n=== {folder}/{script} ===", flush=True)
    command = [sys.executable, str(path)]
    if path.suffix == ".ipynb":
        command = [sys.executable, "-c", NOTEBOOK_RUNNER, str(path)]
    env = {**os.environ, "PYSPARK_PYTHON": sys.executable,
           "PYSPARK_DRIVER_PYTHON": sys.executable}
    result = subprocess.run(
        command, cwd=cwd, env=env, text=True,
        stdout=subprocess.PIPE if hide or quiet else None,
        stderr=subprocess.STDOUT if quiet else None)
    if quiet:
        print(result.stdout if result.returncode != 0 else "Done", flush=True)
    elif hide:
        for line in result.stdout.splitlines():
            if not line.startswith(hide):
                print(line)
    if result.returncode != 0:
        sys.exit(f"Stopped: {folder}/{script} failed (see the error above).")


def main():
    create_database()
    run_sql("eurostat_table.sql", "ahm05_table.sql", "cpm12_table.sql",
            before="DROP TABLE IF EXISTS hicp_food, ahm05_clean, consumer_food_prices")
    run_sql("category_map.sql", before="DROP TABLE IF EXISTS category_map")

    eurostat = "eurostat_pipeline"
    run_step(eurostat, "data_ingestion.py", ROOT)
    run_step(eurostat, "data_transformation.py", ROOT)
    run_step(eurostat, "data_load.py", ROOT)

    ahm05 = "ahm05_pipeline"
    run_step(ahm05, "data_ingestion.py", PIPELINES / ahm05,
             hide="New records inserted:")
    run_step(ahm05, "data_transformation.py", ROOT)
    run_step(ahm05, "data_load.py", ROOT)

    cpm12 = "cpm12_pipeline"
    run_step(cpm12, "data_ingestion.py", ROOT)
    run_step(cpm12, "data_transformation.ipynb", PIPELINES / cpm12,
             quiet=True)
    run_step(cpm12, "data_load.py", ROOT)

    run_sql("join_category.sql")

    print("\nStarting the dashboard (press Ctrl+C to stop)", flush=True)
    subprocess.run([sys.executable, "-m", "streamlit", "run",
                    str(ROOT / "visualizations" / "app.py")], cwd=ROOT)


if __name__ == "__main__":
    main()