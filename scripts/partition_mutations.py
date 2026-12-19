"""Partitioned DML on tables created with the pinned hudi-rs writer."""
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb

con = duckdb.connect(config={'allow_unsigned_extensions': 'true'})
con.execute(f"LOAD '{Path(sys.argv[1]).resolve()}'")


def query(sql):
    return con.execute(sql).fetchall()


def check(path, hive):
    table = 'p.main.records'
    query(f"ATTACH '{path}' AS p (TYPE hudi)")
    history = f"SELECT timestamp FROM hudi_commits('{path}') ORDER BY timestamp"
    first = query(history)[0][0]

    def rows():
        return query(f"SELECT id,label,region,_hoodie_partition_path FROM hudi_scan('{path}') ORDER BY id,region")

    def row(key, label, region):
        return key, label, region, ('region=' if hive else '') + region

    def reject(sql, reason):
        before = rows(), query(history)
        try:
            query(sql)
        except duckdb.Error as exc:
            assert reason in str(exc), exc
        else:
            raise AssertionError(sql)
        assert before == (rows(), query(history))

    a, b = row(1, 'a', 'east'), row(2, 'b', 'west')
    assert rows() == [a, b]
    reject(f"UPDATE {table} SET region='west' WHERE id=1", 'partition')
    query(f"UPDATE {table} SET label=upper(label)")
    assert rows() == [row(1, 'A', 'east'), row(2, 'B', 'west')], rows()
    query(f"UPDATE {table} SET label=lower(label)")
    query(f"UPDATE {table} SET label='edited' WHERE region='east'")
    assert rows() == [row(1, 'edited', 'east'), b], rows()
    merge = f"MERGE INTO {table} t USING (VALUES (1,'new','west'),(3,'c','north')) s(id,label,region) ON t.id=s.id "
    reject(merge + 'WHEN MATCHED THEN UPDATE SET region=s.region', 'partition')
    insert = 'WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.label,s.region)'
    reject(merge.replace('t.id=s.id', 'false') + insert, 'conflicts with record key existence')
    reject(merge.replace("'north'", "'bad/path'") + 'WHEN MATCHED THEN UPDATE SET label=s.label ' + insert,
           'unsupported Hudi partition value')
    before = len(query(history))
    query(merge + 'WHEN MATCHED THEN UPDATE SET label=s.label ' + insert)
    assert len(query(history)) == before + 1
    c = row(3, 'c', 'north')
    assert rows() == [row(1, 'new', 'east'), b, c], rows()
    query(f"DELETE FROM {table} WHERE region='west'")
    assert rows() == [row(1, 'new', 'east'), c], rows()
    query(merge + 'WHEN MATCHED AND t.id=1 THEN DELETE')
    assert rows() == [c], rows()
    query(f"TRUNCATE {table}")
    assert not rows(), rows()
    assert query(f"SELECT id FROM hudi_scan('{path}', as_of=>'{first}') ORDER BY id") == [(1,), (2,)]
    query(f"INSERT INTO {table} VALUES (5,'one','east')")
    query(f"INSERT INTO {table} VALUES (5,'two','west')")
    assert rows() == [row(5, 'one', 'east'), row(5, 'two', 'west')], rows()
    reject(f"DELETE FROM {table} WHERE region='east'", 'ambiguous')
    reject(f"UPDATE {table} SET label='bad' WHERE region='west'", 'ambiguous')
    reject(f"MERGE INTO {table} t USING (VALUES (5)) s(id) ON t.id=s.id AND t.region='east' "
           "WHEN MATCHED THEN UPDATE SET label='bad'", 'ambiguous')
    reject(f"TRUNCATE {table}", 'distinct record keys')
    query('DETACH p')
    print(path.name, 'passed')


with tempfile.TemporaryDirectory() as tmp:
    subprocess.run([sys.argv[2], tmp], check=True)
    for kind in ('cow', 'mor'):
        for hive in (True, False):
            check(Path(tmp) / f'{kind}_part_{str(hive).lower()}', hive)
