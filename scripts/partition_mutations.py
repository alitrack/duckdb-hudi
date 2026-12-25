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


def check_layout(path, version, keygen):
    properties = (path / '.hoodie' / 'hoodie.properties').read_text().splitlines()
    assert f'hoodie.table.version={version}' in properties, path
    assert f'hoodie.table.keygenerator.type={keygen}' in properties, path
    if version == 8:
        assert 'hoodie.write.complex.keygen.new.encoding=true' in properties, path


def check(path, hive, complex_keys):
    check_layout(path, 9 if hive or complex_keys else 8, 'COMPLEX' if complex_keys else 'SIMPLE')
    table = 'p.main.records'
    query(f"ATTACH '{path}' AS p (TYPE hudi)")
    history = f"SELECT timestamp FROM hudi_commits('{path}') ORDER BY timestamp"
    first = query(history)[0][0]

    def rows():
        return query(f"SELECT id,label,region,_hoodie_record_key,_hoodie_partition_path "
                     f"FROM hudi_scan('{path}') ORDER BY id,region")

    def row(key, label, region):
        stored_key = f'id:{key}' if complex_keys else str(key)
        return key, label, region, stored_key, ('region=' if hive else '') + region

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
    assert query(f"SELECT rowid FROM {table} ORDER BY id") == [(a[3],), (b[3],)]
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
           "unsupported Hudi partition path component for field 'region'")
    before = len(query(history))
    query(merge + 'WHEN MATCHED THEN UPDATE SET label=s.label ' + insert)
    assert len(query(history)) == before + 1
    c = row(3, 'c', 'north')
    assert rows() == [row(1, 'new', 'east'), b, c], rows()
    query(f"DELETE FROM {table} WHERE id=2")
    assert rows() == [row(1, 'new', 'east'), c], rows()
    delete = merge + 'WHEN MATCHED AND t.id=1 THEN DELETE '
    if complex_keys:
        # The insert branch binds but both source keys already exist. The mixed
        # plan therefore takes the delete-only write path at runtime.
        delete += insert + ' '
    assert query(delete + 'RETURNING merge_action,id,label') == [('DELETE', 1, 'new')]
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
            layout = str(hive).lower()
            check(Path(tmp) / f'{kind}_part_{layout}', hive, complex_keys=False)
            check(Path(tmp) / f'{kind}_complex_{layout}', hive, complex_keys=True)
            path = Path(tmp) / f'{kind}_multi_{layout}'
            check_layout(path, 9, 'COMPLEX')
            query(f"ATTACH '{path}' AS p (TYPE hudi)")
            table = "p.main.records"
            history = f"SELECT timestamp FROM hudi_commits('{path}') ORDER BY timestamp"
            first = query(history)[0][0]
            prefix, separator = ('region=', '/zone=') if hive else ('', '/')
            expected = [
                (1, 'a', 'east', 10, 'id:1', f'{prefix}east{separator}10'),
                (2, 'b', 'west', 20, 'id:2', f'{prefix}west{separator}20'),
            ]
            select = (f"SELECT id,label,region,zone,_hoodie_record_key,_hoodie_partition_path "
                      f"FROM hudi_scan('{path}') ORDER BY id")
            assert query(select) == expected
            for sql in (f"UPDATE {table} SET zone=30 WHERE id=1",
                        f"MERGE INTO {table} t USING (SELECT 1 id) s ON t.id=s.id "
                        "WHEN MATCHED THEN UPDATE SET region='north'"):
                before = query(history)
                try:
                    query(sql)
                except duckdb.Error as exc:
                    assert 'partition' in str(exc), exc
                else:
                    raise AssertionError(sql)
                assert query(history) == before
            query(f"UPDATE {table} SET label='edited' WHERE region='east' AND zone=10")
            before = len(query(history))
            result = query(f"MERGE INTO {table} t USING (VALUES (1,'merged','east',10), "
                           "(2,'removed','west',20),(3,'new','north',30)) s(id,label,region,zone) ON t.id=s.id "
                           "WHEN MATCHED AND t.id=2 THEN DELETE WHEN MATCHED THEN UPDATE SET label=s.label "
                           "WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.label,s.region,s.zone) "
                           "RETURNING merge_action,id,label,zone")
            assert sorted(result) == [('DELETE',2,'b',20), ('INSERT',3,'new',30), ('UPDATE',1,'merged',10)], result
            assert len(query(history)) == before + 1
            assert query(select) == [
                (1, 'merged', 'east', 10, 'id:1', f'{prefix}east{separator}10'),
                (3, 'new', 'north', 30, 'id:3', f'{prefix}north{separator}30'),
            ]
            query(f"DELETE FROM {table} WHERE zone=30")
            assert [row[0] for row in query(select)] == [1]
            query(f"TRUNCATE {table}")
            assert not query(select)
            assert query(f"SELECT id FROM hudi_scan('{path}', as_of=>'{first}') ORDER BY id") == [(1,), (2,)]
            query('DETACH p')
