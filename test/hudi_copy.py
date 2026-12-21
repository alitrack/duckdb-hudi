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

            attach = f"ATTACH {target} AS attached (TYPE hudi);"
            records = "attached.main.records"
            latest = f"SELECT id, label FROM {records} WHERE id IN (1, 9000) ORDER BY id;"
            expect(
                f"{attach} INSERT INTO {records} VALUES (9000, 'new'); {latest}",
                f"1,{seed_label}", "9000,new",
            )
            expect(
                f"{attach} UPDATE {records} SET label = upper(label) || '-edited' WHERE id = 9000; {latest}",
                f"1,{seed_label}", "9000,NEW-edited",
            )
            expect(
                f"{attach} DELETE FROM {records} WHERE id = 9000; {latest}",
                f"1,{seed_label}",
            )
            after_dml = checked_output(run(timeline))
            assert after_dml[:len(committed)] == committed and len(after_dml) == len(committed) + 3, after_dml
            expect(f"{attach} UPDATE {records} SET label = 'unused' WHERE id = -1;")
            expect(f"{attach} DELETE FROM {records} WHERE id = -1;")
            reject(f"{attach} UPDATE {records} SET id = 10000 WHERE id = 1;", "cannot change record key")
            reject(f"{attach} BEGIN; DELETE FROM {records} WHERE id = 1;", "requires autocommit")
            expect(timeline, *after_dml)
            expect(f"SELECT count(*) FROM hudi_scan({target}, as_of => '{committed[-1]}');", "4099")
            print(f"{kind}: INSERT, UPDATE, DELETE and snapshot preservation verified")

            if kind == "mor":
                compact = f"CALL hudi_compact({target});"
                groups = checked_output(run(compact))
                assert len(groups) == 1 and int(groups[0]) > 0, groups
                expect(compact, "0")
                expect(count, "4099")
                print(f"{kind}: compaction preserved the snapshot and a second call made no changes")

            history = checked_output(run(
                f"SELECT max(timestamp) FROM hudi_commits({target});"
            ))[0]
            expect(f"{attach} TRUNCATE TABLE {records}; SELECT count(*) FROM {records};", "0")
            expect(f"SELECT count(*) FROM hudi_scan({target}, as_of => '{history}');", "4099")
            print(f"{kind}: TRUNCATE cleared the latest snapshot and preserved history")

            expect(f"{attach} INSERT INTO {records} VALUES (1, 'before-merge');")
            before_merge = checked_output(run(timeline))
            merge = (
                f"MERGE INTO {records} AS t USING (VALUES "
                f"(1::BIGINT, 'merged'), (2::BIGINT, 'inserted')) AS s(id, label) ON t.id = s.id "
                f"WHEN MATCHED THEN UPDATE SET label = s.label "
                f"WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.label);"
            )
            expect(f"{attach} {merge} SELECT id, label FROM {records} ORDER BY id;", "1,merged", "2,inserted")
            before_conflict = checked_output(run(timeline))
            assert before_conflict[:-1] == before_merge and len(before_conflict) == len(before_merge) + 1
            reject(f"{attach} {merge.replace('t.id = s.id', 'false')}", "conflicts with record key existence")
            expect(timeline, *before_conflict)
            print(f"{kind}: MERGE updated and inserted records in one commit")

            def merge_rows(values, actions):
                return (
                    f"{attach} MERGE INTO {records} AS t USING (VALUES {values}) AS s(id, label) "
                    f"ON t.id = s.id {actions};"
                )

            rows = f"SELECT id, label FROM {records} ORDER BY id;"
            update = "WHEN MATCHED THEN UPDATE SET label = s.label"
            insert = "WHEN NOT MATCHED THEN INSERT (label, id) VALUES (s.label, s.id)"
            source = "(1, 'changed'), (3, 'new')"
            expect(merge_rows(source, update + " RETURNING merge_action,id,label") + rows,
                   "UPDATE,1,changed", "1,changed", "2,inserted")
            expect(merge_rows("(1, 'ignored'), (3, 'new')", insert) + rows,
                   "1,changed", "2,inserted", "3,new")
            conditional = (
                "WHEN MATCHED AND t.label = 'changed' THEN UPDATE SET label = s.label "
                "WHEN NOT MATCHED AND s.label IS NOT NULL THEN INSERT VALUES (s.id, s.label)"
            )
            expect(merge_rows("(1, 'done'), (2, 'skip'), (4, NULL), (5, 'added')", conditional) + rows,
                   "1,done", "2,inserted", "3,new", "5,added")
            after_merge = checked_output(run(timeline))
            assert after_merge[:-3] == before_conflict
            expect(f"SELECT id, label FROM hudi_scan({target}, as_of => '{before_conflict[-1]}') ORDER BY id;",
                   "1,merged", "2,inserted")
            expect(merge_rows(source, insert))
            expect(merge_rows("(42, 'absent')", update))
            expect(merge_rows("(1, 'skip'), (4, NULL)", conditional))
            reject(merge_rows("(1, 'a'), (1, 'b')", update), "distinct record keys")
            reject(merge_rows("(4, 'a'), (4, 'b')", insert), "distinct record keys")

            expect(merge_rows("(42, 'absent')", update + " RETURNING *"))
            reject(merge_rows("(1, 'a'), (1, 'b')", update + " RETURNING *"), "distinct record keys")
            reject(merge_rows("(1, 'a'), (1, 'b')", "WHEN MATCHED THEN DELETE"), "distinct non-NULL")
            expect(timeline, *after_merge)
            expect(merge_rows("(1, NULL), (2, 'delete'), (4, 'absent')",
                              "WHEN MATCHED AND s.label = 'delete' THEN DELETE RETURNING merge_action,id,label") + rows,
                   "DELETE,2,inserted", "1,done", "3,new", "5,added")
            assert checked_output(run(timeline))[:-1] == after_merge
            all_commits = f"SELECT timestamp FROM hudi_commits({target}) ORDER BY timestamp;"
            original = checked_output(run(all_commits))
            sync = ("WHEN MATCHED AND s.id=1 THEN DELETE " + update + " " + insert +
                    " WHEN NOT MATCHED BY SOURCE THEN DELETE")
            expect(merge_rows("(1, 'gone'), (3, 'updated'), (6, 'added')", sync) + rows,
                   "3,updated", "6,added")
            assert checked_output(run(all_commits))[:-1] == original
            expect(f"SELECT id,label FROM hudi_scan({target}, as_of=>'{original[-1]}') ORDER BY id;",
                   "1,done", "3,new", "5,added")
            print(f"{kind}: conditional and mixed MERGE, no-ops and failures verified")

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

            def write_attachment(uri, kind, create=False):
                options = ""
                if create:
                    options = ", RECORD_KEY 'id'"
                    if kind == "mor":
                        options += ", MERGE_ON_READ true"
                return f"ATTACH {literal(uri)} AS ddl (TYPE hudi{options});"

            for kind, action in [("cow", "commit"), ("mor", "deltacommit")]:
                records = "ddl.main.records"
                schema = f"CREATE TABLE {records} (id BIGINT, label VARCHAR);"
                read_only = secret("READ_")
                create_uri = f"{root}/create-{kind}"
                ctas_uri = f"{root}/ctas-{kind}"
                neighbor_uri = ctas_uri + "-neighbor"
                create = write_attachment(create_uri, kind, create=True)
                ctas = write_attachment(ctas_uri, kind, create=True)
                neighbor = write_attachment(neighbor_uri, kind, create=True)
                stats = f"SELECT count(*) FROM hudi_commits({literal(ctas_uri)}) WHERE action = '{action}';"
                reject(f"{create} {schema}", "403", read_only)
                expect(f"{create} {schema} SELECT count(*) FROM {records};", "0")
                expect(
                    f"{write_attachment(create_uri, kind)} INSERT INTO {records} VALUES (1, 'created'); "
                    f"SELECT id, label FROM {records};",
                    "1,created",
                )
                drop_create = f"{write_attachment(create_uri, kind)} DROP TABLE {records};"
                reject(drop_create, "403", read_only)
                expect(f"SELECT id, label FROM hudi_scan({literal(create_uri)});", "1,created", initialization=read_only)
                expect(drop_create)
                reject(f"SELECT * FROM hudi_scan({literal(create_uri)});", "hudi_scan")
                expect(f"{create} {schema} DROP TABLE {records};")

                # A failed first commit must leave neither a table nor a
                # reservation that would block a retry of the same path.
                reject(
                    f"{ctas} CREATE TABLE {records} AS SELECT NULL::BIGINT AS id, 'bad' AS label;",
                    "failed to create Hudi table",
                )
                reject(f"SELECT * FROM hudi_scan({literal(ctas_uri)});", "hudi_scan")
                expect(
                    f"{ctas} CREATE TABLE {records} AS "
                    f"SELECT i AS id, 'ctas' AS label FROM range(1, 4099) AS r(i); "
                    f"SELECT count(*), sum(id) FROM {records}; {stats}",
                    "4098,8398851", "1",
                )
                reject(f"{ctas} {schema}", "target prefix is not empty")
                expect(f"{ctas} {schema.replace('CREATE TABLE', 'CREATE TABLE IF NOT EXISTS')}")
                expect(stats, "1")
                expect(f"{neighbor} {schema} INSERT INTO {records} VALUES (7, 'neighbor');")
                expect(f"{write_attachment(ctas_uri, kind)} DROP TABLE {records};")
                expect(f"SELECT id, label FROM hudi_scan({literal(neighbor_uri)});", "7,neighbor")
                expect(f"{write_attachment(neighbor_uri, kind)} DROP TABLE {records};")
                expect(f"{ctas} {schema} DROP TABLE {records};")
                reject(f"{write_attachment(root + '/' + kind, kind)} DROP TABLE {records};", "created by DuckDB")

                print(f"{kind}: Silo CREATE, CTAS, DROP, failed CTAS retry, and prefix isolation verified")
        else:
            assert not Path(missing).exists()

            for kind, mor in [("cow", "false"), ("mor", "true")]:
                path = literal(Path(directory) / f"first_merge_{kind}")
                attach = f"ATTACH {path} AS fresh (TYPE hudi, RECORD_KEY 'id', MERGE_ON_READ {mor});"
                merge = (
                    "MERGE INTO fresh.main.records AS t USING (VALUES (1, 'first')) AS s(id, label) "
                    "ON t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.label);"
                )
                commits = f"SELECT count(*) FROM hudi_commits({path});"
                expect(
                    f"{attach} CREATE TABLE fresh.main.records (id BIGINT, label VARCHAR); "
                    f"{merge} {commits} {merge} {commits} SELECT id, label FROM fresh.main.records;",
                    "1", "1", "1,first",
                )

            create_path = Path(directory) / "create"
            create = f"ATTACH {literal(create_path)} AS new_table (TYPE hudi, RECORD_KEY 'id');"
            expect(
                f"{create} CREATE TABLE new_table.main.records (id BIGINT, label VARCHAR); "
                f"INSERT INTO new_table.main.records VALUES (1, 'created'); "
                f"SELECT id, label FROM new_table.main.records;",
                "1,created",
            )
            expect(f"ATTACH {literal(create_path)} AS created (TYPE hudi); DROP TABLE created.main.records;")
            assert not create_path.exists()
            ctas_path = Path(directory) / "ctas"
            ctas = f"ATTACH {literal(ctas_path)} AS new_table (TYPE hudi, RECORD_KEY 'id', MERGE_ON_READ true);"
            reject(
                f"{ctas} CREATE TABLE new_table.main.records AS SELECT NULL::BIGINT AS id, 'bad' AS label;",
                "failed to create Hudi table",
            )
            assert not ctas_path.exists()
            expect(
                f"{ctas} CREATE TABLE new_table.main.records AS SELECT 1::BIGINT AS id, 'ctas' AS label; "
                f"SELECT id, label FROM new_table.main.records;",
                "1,ctas",
            )
            print("local CREATE, CTAS and DROP verified")

    reject(
        "COPY (SELECT 1 AS id) TO 'https://example.test/table' (FORMAT HUDI);",
        "absolute local path or an s3:// table URI",
    )


if __name__ == "__main__":
    main()
