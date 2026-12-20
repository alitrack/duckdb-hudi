"""Exercise scan admission with the built extension. Run from the repo root."""
import ctypes
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

import duckdb


con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
con.execute(f"LOAD '{Path(sys.argv[1]).resolve()}'")
root = Path("test/fixture")
cow = root / "cow_v6_nonpartitioned"
mor = root / "mor_v6_simplekeygen_nonhivestyle"
part = root / "cow_v6_simplekeygen_nonhivestyle"


def expect(sql, result):
    actual = con.execute(sql).fetchall()
    assert actual == [(result,)], (sql, actual)


def reject(sql, reason):
    try:
        con.execute(sql).fetchall()
    except duckdb.Error as exc:
        assert reason in str(exc), (sql, exc)
        return
    raise AssertionError(sql)


def check_opens():
    # Watch the physical files themselves, including the hidden MoR log.
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
    assert fd >= 0
    try:
        files = [p for p in mor.rglob('*') if '.hoodie' not in p.parts and
                 (p.suffix == '.parquet' or '.log.' in p.name)]
        assert len(files) == 4
        for path in files:
            assert libc.inotify_add_watch(fd, os.fsencode(path), 0x20) >= 0  # IN_OPEN
        size = sum(p.stat().st_size for p in files)
        for name, total in [('max_files', len(files)), ('max_bytes', size), ('max_records', 4)]:
            reject(f"select * from hudi_scan('{mor}', {name} => {total-1}) limit 1",
                   f"{name} exceeded: planned {total}, limit {total-1}")
        try:
            events = os.read(fd, 4096)
        except BlockingIOError:
            events = b''
        assert not events, events
        expect(f"select count(*) from hudi_scan('{mor}', max_files=>4, max_bytes=>{size}, max_records=>4)", 4)
        assert os.read(fd, 4096), 'watch failed to observe the admitted scan'
    finally:
        os.close(fd)


con.execute("SET hudi_duckdb_file_system_local=true")
for engine in ['false', 'true']:
    con.execute(f"SET hudi_duckdb_file_system={engine}")
    if sys.platform == 'linux':
        check_opens()
    expect(f"select count(*) from read_hudi('{cow}', max_files=>1, max_records=>4, max_bytes=>441520)", 4)
    reject(f"select count(*) from hudi_scan('{cow}', max_records=>3)", 'max_records exceeded: planned 4, limit 3')
    expect(f"select count(*) from hudi_scan('{cow}', as_of=>'20240418173550988', max_records=>3)", 3)
    expect(f"select count(*) from hudi_scan('{part}', max_files=>1) where byteField=10", 2)
    expect(f"select count(*) from hudi_scan('{part}', max_files=>0) where byteField=98", 0)
    reject(f"explain select * from hudi_scan('{part}', max_files=>2)", 'max_files exceeded: planned 3, limit 2')
    expect(f"select count(*) from hudi_scan('{root}/int_to_string_cow', max_files=>2) where v='50'", 1)
    con.execute(f"prepare capped_query as select * from hudi_scan('{cow}', max_files=>0)")
    reject('execute capped_query', 'max_files exceeded: planned 1, limit 0')
    con.execute('deallocate capped_query')
    for bad in ['NULL', '-1', '1.5', "'9223372036854775808'"]:
        reject(f"select * from hudi_scan('{cow}', max_files=>{bad})", 'non-negative BIGINT')

with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp) / 'records'
    con.execute(f"ATTACH '{path}' AS capped (TYPE hudi, RECORD_KEY 'id', MAX_FILES 0)")
    con.execute('create table capped.main.records(id bigint)')
    expect('select count(*) from capped.main.records', 0)
    con.execute('insert into capped.main.records values (1)')
    reject('select * from capped.main.records', 'max_files exceeded: planned 1, limit 0')
    con.execute('detach capped')
    con.execute(f"ATTACH '{path}' AS capped (TYPE hudi, MAX_RECORDS 1)")
    expect('select count(*) from capped.main.records', 1)
    con.execute('detach capped')
    copy = shutil.copytree(cow, Path(tmp) / 'missing')
    commit = copy / '.hoodie/20240418173551906.commit'
    data = json.loads(commit.read_text())
    del next(iter(data['partitionToWriteStats'].values()))[0]['numWrites']
    commit.write_text(json.dumps(data))
    reject(f"select * from hudi_scan('{copy}', max_records=>100)", 'cannot verify max_records')
print('scan budget checks passed')
