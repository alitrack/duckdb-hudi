"""Exercise DuckDB COPY TO against local or S3 tables seeded through hudi-rs."""

import os
import subprocess
import sys
import tempfile
from pathlib import Path


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def main():
    duckdb, extension, seeder, *s3_arguments = sys.argv[1:]
    seed_env = None
    duckdb_env = None
    setup = ""
    if s3_arguments:
        httpfs, s3_root = s3_arguments
        endpoint = os.environ["HUDI_TEST_S3_ENDPOINT"]
        seed_env = {
            **os.environ,
            "AWS_ACCESS_KEY_ID": os.environ["HUDI_TEST_S3_ACCESS_KEY"],
            "AWS_SECRET_ACCESS_KEY": os.environ["HUDI_TEST_S3_SECRET_KEY"],
            "AWS_ENDPOINT": f"http://{endpoint}",
            "AWS_ENDPOINT_URL": f"http://{endpoint}",
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true",
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        }
        duckdb_env = {
            **os.environ,
            "AWS_ACCESS_KEY_ID": "wrong_ambient_test_key",
            "AWS_SECRET_ACCESS_KEY": "wrong_ambient_test_secret",
            "AWS_ENDPOINT": "http://127.0.0.1:1",
            "AWS_ENDPOINT_URL": "http://127.0.0.1:1",
        }
        load_httpfs = f"LOAD {literal(httpfs)};"
        scope = literal(s3_root.rstrip("/") + "/")

        def secret(role):
            return (
                f"{load_httpfs} CREATE TEMPORARY SECRET (TYPE s3, PROVIDER config, "
                f"KEY_ID {literal(os.environ[f'HUDI_TEST_S3_{role}ACCESS_KEY'])}, "
                f"SECRET {literal(os.environ[f'HUDI_TEST_S3_{role}SECRET_KEY'])}, "
                f"ENDPOINT {literal(endpoint)}, REGION 'us-east-1', "
                f"URL_STYLE 'path', USE_SSL false, SCOPE {scope});"
            )

        setup = secret("")

    def run(sql, initialization=None, env=None):
        prefix = setup if initialization is None else initialization
        result = subprocess.run(
            [duckdb, "-unsigned", "-batch", "-bail", "-csv", "-noheader"],
            input=f"LOAD {literal(extension)};\n{prefix}\n{sql}\n",
            text=True,
            capture_output=True,
            env=duckdb_env if env is None else env,
            check=False,
        )
        if seed_env and "CREATE TEMPORARY SECRET" in prefix and result.stdout.startswith("true\n"):
            result.stdout = result.stdout[len("true\n"):]
        if seed_env and result.stderr:
            # Keep fixture credentials out of failed test logs.
            for role in ("", "READ_"):
                for key in ("ACCESS_KEY", "SECRET_KEY"):
                    value = os.environ.get(f"HUDI_TEST_S3_{role}{key}")
                    if value:
                        result.stderr = result.stderr.replace(value, "[redacted]")
        return result

    def checked_output(result):
        assert result.returncode == 0, result.stderr
        return result.stdout.splitlines()

    def expect(sql, *lines, initialization=None):
        actual = checked_output(run(sql, initialization))
        assert actual == list(lines), actual

    def reject(sql, error, initialization=None, env=None):
        result = run(sql, initialization, env)
        assert result.returncode != 0 and error in result.stderr, result.stderr

    with tempfile.TemporaryDirectory(prefix="duckdb-hudi-copy-") as directory:
        root = s3_root.rstrip("/") if s3_arguments else directory
        subprocess.run([seeder, root], env=seed_env, check=True)
        for kind, action in [("cow", "commit"), ("mor", "deltacommit")]:
            target = literal(f"{root}/{kind}")
            timeline = f"SELECT timestamp FROM hudi_commits({target}) WHERE action = '{action}' ORDER BY timestamp;"
            before = checked_output(run(timeline))
            has_log_update = bool(s3_arguments) and kind == "mor"
            assert len(before) == (2 if has_log_update else 1), before
            seed_label = "seed-updated" if has_log_update else "seed"

            def copy(query, options=""):
                return f"COPY ({query}) TO {target} (FORMAT HUDI{options});"

            count = f"SELECT count(*) FROM hudi_scan({target});"
            query = "SELECT i AS id, 'appended' AS label FROM range(2, 4100) AS t(i)"
            expect(
                f"{count} {copy(query)} {count} "
                f"SELECT count(*) FROM hudi_scan({target}) WHERE label = 'appended'; "
                f"SELECT label FROM hudi_scan({target}) WHERE id = 1;",
                "1", "4099", "4098", seed_label,
            )
            committed = checked_output(run(timeline))
            assert committed[:-1] == before and len(committed) == len(before) + 1, committed
            expect(f"SELECT id, label FROM hudi_scan({target}, as_of => '{before[-1]}');", f"1,{seed_label}")
            expect(copy(f"{query} WHERE false"))
            reject(copy("SELECT 'wrong' AS id"), "failed to append")
            reject(copy(query, ", OVERWRITE true"), "only FORMAT HUDI")
            reject(f"BEGIN; {copy(query)}", "requires autocommit")
            reject(f"SET enable_external_access = false; {copy(query)}", "enable_external_access")
            if s3_arguments:
                reject(
                    f"SET disabled_filesystems = 'S3FileSystem'; {copy(query)}",
                    "remote file system disabled",
                )
                reject(copy(query), "requires a matching DuckDB S3 secret", load_httpfs, seed_env)
                read_only = secret("READ_")
                expect(count, "4099", initialization=read_only)
                reject(copy(query), "403", read_only)
            else:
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
            expect(timeline, *committed)
            print(f"{kind}: one append commit, snapshot and time travel verified")

        missing = f"{root}/missing"
        reject(
            f"COPY (SELECT 1 AS id) TO {literal(missing)} (FORMAT HUDI);",
            "failed to append" if s3_arguments else "requires an existing Hudi table directory",
        )
        if s3_arguments:
            alias = literal(f"{root}/cow/../mor")
            reject(
                f"COPY (SELECT 6000::BIGINT AS id, 'unused' AS label) TO {alias} (FORMAT HUDI);",
                "requires a canonical s3:// table URI",
            )
        else:
            assert not Path(missing).exists()

    reject(
        "COPY (SELECT 1 AS id) TO 'https://example.test/table' (FORMAT HUDI);",
        "absolute local path or an s3:// table URI",
    )


if __name__ == "__main__":
    main()
