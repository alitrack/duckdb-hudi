"""Schema-only ADD COLUMN, including stale attachments and historical binds."""
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb


def check(con, path):
    def query(sql):
        return con.execute(sql).fetchall()

    query(f"ATTACH '{path}' AS p (TYPE hudi)")
    query(f"ATTACH '{path}' AS stale (TYPE hudi)")
    history = f"SELECT timestamp FROM hudi_commits('{path}') ORDER BY timestamp"
    rows = "SELECT * FROM p.main.records ORDER BY id"
    alter = "ALTER TABLE p.main.records ADD COLUMN "
    before = query(history)
    first = before[-1][0]
    query(alter + 'source VARCHAR')
    after = query(history)
    assert after[:-1] == before
    assert query(rows) == [(1, 'seed', None)]
    assert query('SELECT source FROM p.main.records WHERE source IS NULL') == [(None,)]
    query(alter + 'IF NOT EXISTS SOURCE VARCHAR')
    assert query(history) == after
    for sql in [alter + 'SOURCE VARCHAR', alter + "bad VARCHAR DEFAULT 'x'",
                alter + 'bad VARCHAR NOT NULL', alter + 'bad VARCHAR UNIQUE',
                alter + 'bad DECIMAL(12,2)', alter + 'bad VARCHAR DEFAULT uuid()::VARCHAR',
                alter + '_hoodie_bad VARCHAR', alter + '"not valid" VARCHAR',
                'ALTER TABLE stale.main.records ADD COLUMN other VARCHAR',
                "INSERT INTO stale.main.records VALUES (9, 'stale')"]:
        try:
            query(sql)
        except duckdb.Error:
            pass
        else:
            raise AssertionError(sql)
        assert query(history) == after and query(rows) == [(1, 'seed', None)], sql
    query("INSERT INTO p.main.records VALUES (2, 'added', 'new')")
    query(alter + 'note VARCHAR')
    assert query(rows) == [(1, 'seed', None, None), (2, 'added', 'new', None)]
    query("UPDATE p.main.records SET note='updated' WHERE id=1")
    for instant, expected in [(first, (1, 'seed')), (after[-1][0], (1, 'seed', None))]:
        con.execute(f"SELECT * FROM hudi_scan('{path}', as_of => '{instant}')")
        names = [col[0] for col in con.description if not col[0].startswith('_hoodie_')]
        assert names == ['id', 'label', 'source'][:len(expected)], names
        assert query(f"SELECT {','.join(names)} FROM read_hudi('{path}', as_of => '{instant}')") == [expected]
    query('DETACH stale')
    query('DETACH p')
    query(f"ATTACH '{path}' AS p (TYPE hudi)")
    assert query(rows) == [(1, 'seed', None, 'updated'), (2, 'added', 'new', None)]
    query('DETACH p')
    print(path, 'ADD COLUMN passed')


def types(con, path):
    con.execute(f"ATTACH '{path}' AS p (TYPE hudi)")
    table = 'p.main.records'
    for name, kind in [('flag', 'BOOLEAN'), ('i', 'INTEGER'), ('big', 'BIGINT'),
                       ('f', 'FLOAT'), ('d', 'DOUBLE'), ('raw', 'BLOB')]:
        con.execute(f'ALTER TABLE {table} ADD COLUMN {name} {kind}')
    con.execute(f"INSERT INTO {table} VALUES (3, 'typed', NULL, NULL, true, 4, 5000000000, 0.5, 0.25, 'abc')")
    assert con.execute(f'SELECT flag,i,big,f,d,raw FROM {table} ORDER BY id').fetchall() == [
        (None,) * 6, (None,) * 6, (True, 4, 5000000000, 0.5, 0.25, b'abc')]
    con.execute('DETACH p')
    print(path, 'primitive types passed')


if __name__ == '__main__':
    connection = duckdb.connect(config={'allow_unsigned_extensions': 'true'})
    connection.execute(f"LOAD '{Path(sys.argv[1]).resolve()}'")
    with tempfile.TemporaryDirectory() as root:
        subprocess.run([sys.argv[2], root], check=True)
        for layout in ('cow', 'mor'):
            check(connection, Path(root) / layout)
            types(connection, Path(root) / layout)
