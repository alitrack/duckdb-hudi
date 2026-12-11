"""Exercise DuckDB COPY TO with tables seeded directly through hudi-rs."""

import subprocess
import sys
import tempfile
from pathlib import Path


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def main():
    duckdb, extension, seeder = sys.argv[1:]

    def run(sql):
        return subprocess.run(
            [duckdb, "-unsigned", "-batch", "-bail", "-csv", "-noheader"],
            input=f"LOAD {literal(extension)};\n{sql}\n",
            text=True,
            capture_output=True,
            check=False,
        )

    def expect(sql, *lines):
        result = run(sql)
        assert result.returncode == 0, result.stderr
        assert result.stdout.splitlines() == list(lines), result.stdout

    def reject(sql, error):
        result = run(sql)
        assert result.returncode != 0 and error in result.stderr, result.stderr

    with tempfile.TemporaryDirectory(prefix="duckdb-hudi-copy-") as directory:
        subprocess.run([seeder, directory], check=True)
        for kind, action in [("cow", "commit"), ("mor", "deltacommit")]:
            table = Path(directory) / kind
            target = literal(table)
            timeline = table / ".hoodie" / "timeline"
            before = set(timeline.glob(f"*.{action}"))
            assert len(before) == 1, before
            seed_instant = next(iter(before)).stem.split("_")[0]

            def copy(query, options=""):
                return f"COPY ({query}) TO {target} (FORMAT HUDI{options});"

            count = f"SELECT count(*) FROM hudi_scan({target});"
            query = "SELECT i AS id, 'appended' AS label FROM range(2, 4100) AS t(i)"
            expect(
                f"{count} {copy(query)} {count} "
                f"SELECT count(*) FROM hudi_scan({target}) WHERE label = 'appended';",
                "1", "4099", "4098",
            )
            committed = set(timeline.glob(f"*.{action}"))
            assert len(committed - before) == 1, committed
            expect(f"SELECT id, label FROM hudi_scan({target}, as_of => '{seed_instant}');", "1,seed")
            expect(copy(f"{query} WHERE false"))
            reject(copy("SELECT 'wrong' AS id"), "failed to append")
            reject(copy(query, ", OVERWRITE true"), "only FORMAT HUDI")
            reject(f"BEGIN; {copy(query)}", "requires autocommit")
            reject(f"SET enable_external_access = false; {copy(query)}", "enable_external_access")
            reject(
                f"SET disabled_filesystems = 'LocalFileSystem'; {copy(query)}",
                "LocalFileSystem disabled",
            )
            reject(
                copy("SELECT i AS id, 'unused' AS label FROM range(100001) AS t(i)"),
                "limited to 100000 rows",
            )
            reject(
                copy("SELECT 5000::BIGINT AS id, repeat('x', 67108864) AS label"),
                "limited to 64 MiB",
            )
            expect(count, "4099")
            assert set(timeline.glob(f"*.{action}")) == committed
            print(f"{kind}: one append commit, snapshot and time travel verified")

        missing = Path(directory) / "missing"
        reject(
            f"COPY (SELECT 1 AS id) TO {literal(missing)} (FORMAT HUDI);",
            "requires an existing Hudi table directory",
        )
        assert not missing.exists()

    reject(
        "COPY (SELECT 1 AS id) TO 's3://bucket/table' (FORMAT HUDI);",
        "absolute local table path",
    )


if __name__ == "__main__":
    main()
