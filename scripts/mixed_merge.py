"""Compare ordered MERGE actions with native DuckDB and check commit boundaries."""
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb


def check(con, path, partitioned=False):
    def query(sql):
        return con.execute(sql).fetchall()

    query(f"ATTACH '{path}' AS p (TYPE hudi)")
    target = 'p.main.records'
    history = f"SELECT timestamp, action FROM hudi_commits('{path}') ORDER BY timestamp"
    fields = 'id,label,region' if partitioned else 'id,label'
    extra = ", 'north'" if partitioned else ''
    query(f"INSERT INTO {target} SELECT i, 'old'{extra} FROM range(3, 9) r(i)")
    query(f"UPDATE {target} SET label='changed' WHERE id=3")
    query(f"CREATE OR REPLACE TEMP TABLE expected AS FROM {target}")
    rows = f"SELECT * FROM {target} ORDER BY id"

    def compare(source, actions, changed, replacement=False):
        sql = 'MERGE INTO {} t USING ' + source + ' s(id,label) ON t.id=s.id ' + actions
        before, old = query(history), query(rows)
        assert query(sql.format('expected')) == [(changed,)]
        assert query(sql.format(target)) == [(changed,)]
        assert query(rows) == query('SELECT * FROM expected ORDER BY id')
        after = query(history)
        if changed:
            assert after[:-1] == before, (before, after)
            if replacement:
                assert after[-1][1] == 'replacecommit', after
            assert query(f"SELECT {fields} FROM hudi_scan('{path}', as_of => '{before[-1][0]}') ORDER BY id") == old
        else:
            assert before == after

    source = "(VALUES (1,'u'),(3,'d'),(4,NULL),(5,'skip'),(9,'new'),(10,'other'))"
    actions = f"""WHEN MATCHED AND s.label='skip' THEN DO NOTHING
        WHEN MATCHED AND s.label='d' THEN DELETE
        WHEN MATCHED AND s.label='u' THEN UPDATE SET label='first'
        WHEN MATCHED THEN UPDATE SET label='fallback'
        WHEN NOT MATCHED BY SOURCE AND t.id=6 THEN DELETE
        WHEN NOT MATCHED BY SOURCE AND t.id=7 THEN UPDATE SET label='absent'
        WHEN NOT MATCHED AND s.id=9 THEN INSERT VALUES (s.id,'first insert'{extra})
        WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.label{extra})"""
    compare(source, actions, 7, True)
    compare(source, "WHEN MATCHED THEN DO NOTHING WHEN NOT MATCHED BY SOURCE AND NULL THEN DELETE", 0)
    compare("(VALUES (1,NULL))", "WHEN MATCHED AND NULL THEN DELETE WHEN MATCHED THEN UPDATE SET label='again'", 1)
    compare("(VALUES (1,NULL))", "WHEN NOT MATCHED BY SOURCE AND t.id=8 THEN DELETE", 1)
    compare("(VALUES (9,NULL))", "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.label" + extra + ")", 1)
    for values in ["(1,'d'),(1,'u'),(11,'new')", "(1,'d'),(11,'new'),(11,'new')", "(1,'d'),(NULL,'new')"]:
        before = query(history), query(rows)
        try:
            query(f"MERGE INTO {target} t USING (VALUES {values}) s(id,label) ON t.id=s.id " + actions)
        except duckdb.Error as error:
            assert 'record keys' in str(error), error
        else:
            raise AssertionError(values)
        assert before == (query(history), query(rows))
    if partitioned:
        query(f"INSERT INTO {target} VALUES (1, 'duplicate', 'elsewhere')")
        before = query(history), query(rows + ',region')
        try:
            query(f"MERGE INTO {target} t USING (VALUES (1),(11)) s(id) "
                  "ON t.id=s.id AND t.region='east' WHEN MATCHED THEN DELETE "
                  "WHEN NOT MATCHED THEN INSERT VALUES (s.id,'new','north')")
        except duckdb.Error as error:
            assert 'ambiguous' in str(error), error
        else:
            raise AssertionError('ambiguous target')
        assert before == (query(history), query(rows + ',region'))
    query('DETACH p')
    print(path, 'ordered MERGE passed')


if __name__ == '__main__':
    connection = duckdb.connect(config={'allow_unsigned_extensions': 'true'})
    connection.execute(f"LOAD '{Path(sys.argv[1]).resolve()}'")
    with tempfile.TemporaryDirectory() as root:
        subprocess.run([sys.argv[2], root], check=True)
        for layout in ('cow', 'mor'):
            path = Path(root) / ('empty_' + layout)
            connection.execute(f"ATTACH '{path}' AS fresh (TYPE hudi, RECORD_KEY 'id', "
                               f"MERGE_ON_READ {str(layout == 'mor').lower()})")
            connection.execute('CREATE TABLE fresh.main.records (id BIGINT, label VARCHAR)')
            merge = ("MERGE INTO fresh.main.records t USING (VALUES (1)) s(id) ON t.id=s.id "
                     "WHEN MATCHED AND t.id=2 THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.id,'x')")
            assert connection.execute(merge).fetchall() == [(1,)]
            assert connection.execute(merge).fetchall() == [(0,)]
            assert connection.execute(f"SELECT count(*) FROM hudi_commits('{path}')").fetchone() == (1,)
            connection.execute('DETACH fresh')
            for suffix in ('', '_part_true', '_part_false'):
                check(connection, Path(root) / (layout + suffix), bool(suffix))
