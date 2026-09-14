"""Offline SQLite snapshot checks; no SSH or production writes."""
import importlib.util
import pathlib
import sqlite3
import tempfile
import unittest
from contextlib import contextmanager


@contextmanager
def database_connection(path):
    db = sqlite3.connect(path)
    try:
        with db:
            yield db
    finally:
        db.close()

SPEC = importlib.util.spec_from_file_location('sync_discovery', pathlib.Path(__file__).with_name('sync-discovery.py'))
sync = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sync)


class SnapshotTests(unittest.TestCase):
    def test_snapshot_includes_wal_and_does_not_overwrite(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory).resolve()
            source, output = root / 'source.sqlite', root / 'snapshot.sqlite'
            with database_connection(source) as db:
                db.execute('PRAGMA journal_mode=WAL')
                db.execute('CREATE TABLE torrents (id TEXT PRIMARY KEY)')
                db.execute("INSERT INTO torrents VALUES ('one')")
                db.commit()
                sync.snapshot(source, output)
                with database_connection(output) as copied:
                    self.assertEqual(copied.execute('SELECT id FROM torrents').fetchall(), [('one',)])
                self.assertEqual(output.stat().st_mode & 0o777, 0o600)
                with self.assertRaises(FileExistsError):
                    sync.snapshot(source, output)

    def test_missing_or_symlink_source_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory).resolve()
            source = root / 'missing.sqlite'
            with self.assertRaises(ValueError):
                sync.snapshot(source, root / 'out.sqlite')
            source.symlink_to(root / 'target.sqlite')
            with self.assertRaises(ValueError):
                sync.snapshot(source, root / 'out.sqlite')


from unittest import mock


class ReplacementTests(unittest.TestCase):
    def database(self, path, ident):
        with database_connection(path) as db:
            db.executescript('''CREATE TABLE torrents (
            id TEXT PRIMARY KEY,name TEXT,total_bytes INTEGER,file_count INTEGER,
            first_seen INTEGER,last_seen INTEGER,observations INTEGER,source TEXT,status TEXT,
            attempts INTEGER,next_retry_at INTEGER,error TEXT,raw_info BLOB,files TEXT,
            version TEXT,v1_hash TEXT,v2_hash TEXT);
            CREATE TABLE settings(id INTEGER PRIMARY KEY,enabled INTEGER);
            CREATE TABLE collector_options(id INTEGER PRIMARY KEY,value TEXT);
            CREATE TABLE discovery_aliases(alias TEXT PRIMARY KEY,canonical TEXT);
            CREATE TABLE storage_pause(id INTEGER PRIMARY KEY,reason TEXT);''')
            db.execute('INSERT INTO torrents(id,status) VALUES(?,?)', (ident,'ready'))
            db.execute('INSERT INTO settings VALUES(1,?)',(1 if ident=='source' else 0,))

    def test_replacement_is_complete_and_backup_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=pathlib.Path(tmp).resolve();source,target=root/'source',root/'target'
            self.database(source,'source');self.database(target,'target')
            with mock.patch.object(sync,'active_units',return_value=sync.UNITS), mock.patch.object(sync,'systemctl'), mock.patch.object(sync,'restart_units') as restart:
                report=sync.install_snapshot(source,target)
                restart.assert_called_once_with(sync.UNITS)
            with database_connection(target) as db:
                self.assertEqual(db.execute('SELECT id FROM torrents').fetchall(),[('source',)])
                self.assertEqual(db.execute('SELECT enabled FROM settings').fetchone()[0],1)
            with database_connection(report['backup']) as db:self.assertEqual(db.execute('SELECT id FROM torrents').fetchall(),[('target',)])
            self.assertEqual(target.stat().st_mode & 0o777,0o600)

    def test_failed_restart_rolls_back_and_restarts_previous_units(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=pathlib.Path(tmp).resolve();source,target=root/'source',root/'target'
            self.database(source,'source');self.database(target,'target')
            with mock.patch.object(sync,'active_units',return_value=sync.UNITS), mock.patch.object(sync,'systemctl'), mock.patch.object(sync,'restart_units',side_effect=[TimeoutError('fixture'),None]) as restart:
                with self.assertRaises(TimeoutError):sync.install_snapshot(source,target)
                self.assertEqual(restart.call_count,2)
            with database_connection(target) as db:self.assertEqual(db.execute('SELECT id FROM torrents').fetchall(),[('target',)])

    def test_schema_failure_does_not_stop_services(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=pathlib.Path(tmp).resolve();source,target=root/'source',root/'target'
            source.touch();self.database(target,'target')
            with mock.patch.object(sync,'systemctl') as service:
                with self.assertRaises(ValueError):sync.install_snapshot(source,target)
                service.assert_not_called()

    def test_default_is_preview(self):
        result=__import__('subprocess').run(['python3',str(pathlib.Path(sync.__file__)),'--help'],capture_output=True,text=True,check=True)
        self.assertIn('preview only',result.stdout)
        self.assertIn('--apply',result.stdout)

    def test_export_worker_streams_a_valid_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=pathlib.Path(tmp).resolve();source=root/'source';self.database(source,'source')
            result=__import__('subprocess').run(['python3',sync.__file__,'_export',str(source)],capture_output=True,check=True)
            output=root/'snapshot';output.write_bytes(result.stdout)
            self.assertEqual(sync.inspect_database(output)['states'],{'ready':1})

    def test_bad_upload_checksum_removes_partial_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=pathlib.Path(tmp).resolve();target=root/'target';self.database(target,'target')
            result=__import__('subprocess').run(['python3',sync.__file__,'_receive',str(target),'bad'],input=target.read_bytes(),capture_output=True)
            self.assertNotEqual(result.returncode,0)
            self.assertEqual(list(root.glob('.discovery-sync-upload-*')),[])

    def test_concurrent_install_fails_before_service_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=pathlib.Path(tmp).resolve();source,target=root/'source',root/'target'
            self.database(source,'source');self.database(target,'target')
            with (root/'.discovery-sync.lock').open('w') as guard, mock.patch.object(sync,'systemctl') as service:
                sync.fcntl.flock(guard,sync.fcntl.LOCK_EX|sync.fcntl.LOCK_NB)
                with self.assertRaises(BlockingIOError):sync.install_snapshot(source,target)
                service.assert_not_called()


    def test_local_copy_and_repeat_backup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=pathlib.Path(tmp).resolve();source,target=root/'source',root/'discovery.sqlite'
            self.database(source,'source')
            report=sync.publish_local(source,target)
            self.assertIsNone(report['backup'])
            self.assertEqual(sync.digest(source),sync.digest(target))
            report=sync.publish_local(source,target)
            self.assertEqual(sync.inspect_database(report['backup'])['states'], {'ready': 1})
            self.assertEqual(target.stat().st_mode & 0o777,0o600)

    def test_local_copy_rejects_runtime_database_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=pathlib.Path(tmp).resolve();source=root/'source';self.database(source,'source')
            runtime=root/'.rbittorrent';runtime.mkdir()
            with self.assertRaises(ValueError):sync.publish_local(source,runtime/'discovery.sqlite')


    def test_from_debian_preview_uses_only_debian_without_sudo(self):
        result=__import__('subprocess').CompletedProcess([],0,stdout=b'{"states":{}}')
        with mock.patch.object(sync.sys,'argv',['sync-discovery.py','--from-debian']), mock.patch.object(sync.subprocess,'run',return_value=result) as run, mock.patch('builtins.print'):
            sync.main()
        run.assert_called_once()
        command=run.call_args.args[0]
        self.assertEqual(command[-2],'user@192.0.2.214')
        remote=sync.shlex.split(command[-1])
        self.assertEqual(remote[0],'python3')
        self.assertEqual(remote[-2:],['_inspect',sync.DEFAULT_TARGET])


    def test_snapshot_keeps_one_read_view_during_source_writes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=pathlib.Path(tmp).resolve();source,output=root/'source',root/'output'
            with database_connection(source) as writer:
                writer.execute('PRAGMA journal_mode=WAL')
                writer.execute('CREATE TABLE payload(id INTEGER PRIMARY KEY, value BLOB)')
                writer.executemany('INSERT INTO payload VALUES(?,zeroblob(1048576))',[(i,) for i in range(8)])
                writer.commit()
                changed=[]
                original=sqlite3.connect
                class UpdatingConnection(sqlite3.Connection):
                    def backup(self, target, **kwargs):
                        progress=kwargs['progress']
                        def update(status, remaining, total):
                            if remaining and not changed:
                                writer.execute("UPDATE payload SET value='new' WHERE id=0")
                                writer.commit()
                                changed.append(True)
                            progress(status,remaining,total)
                        kwargs['progress']=update
                        return super().backup(target,**kwargs)
                def connect(*args,**kwargs):
                    if kwargs.get('uri'):
                        kwargs['factory']=UpdatingConnection
                    return original(*args,**kwargs)
                with mock.patch.object(sync.sqlite3,'connect',side_effect=connect):
                    sync.snapshot(source,output)
                self.assertTrue(changed)
                with database_connection(output) as copied:
                    self.assertEqual(copied.execute('SELECT length(value) FROM payload WHERE id=0').fetchone()[0],1048576)


    def test_target_local_uses_ssh_only_for_source(self):
        result=__import__('subprocess').CompletedProcess([],0,stdout=b'{"states":{}}')
        with mock.patch.object(sync.sys,'argv',['sync-discovery.py','--target-local','--source-host','ubuntu@203.0.113.10']), mock.patch.object(sync.subprocess,'run',return_value=result) as run, mock.patch('builtins.print'):
            sync.main()
        self.assertEqual(run.call_count,2)
        self.assertEqual(run.call_args_list[0].args[0][0],'ssh')
        self.assertEqual(run.call_args_list[1].args[0][-2:],['_inspect',sync.DEFAULT_TARGET])
        self.assertEqual(run.call_args_list[1].args[0][0],sync.sys.executable)


    def test_packed_export_ranges_reassemble_exact_source_snapshot(self):
        import subprocess, json, lzma, hashlib
        with tempfile.TemporaryDirectory() as tmp:
            source=pathlib.Path(tmp).resolve()/'source';self.database(source,'source')
            def call(*args):
                return subprocess.run(['python3',sync.__file__,*args],capture_output=True,check=True).stdout
            export=json.loads(call('_prepare-export',str(source)))
            try:
                parts=[]
                for index in range(8):
                    start=export['bytes']*index//8;end=export['bytes']*(index+1)//8
                    parts.append(call('_read-packed',export['path'],str(start),str(end-start)))
                raw=lzma.decompress(b''.join(parts))
                self.assertEqual(len(raw),export['raw_bytes'])
                self.assertEqual(hashlib.sha256(raw).hexdigest(),export['sha256'])
            finally:call('_remove-packed',export['path'])
            self.assertFalse(pathlib.Path(export['path']).parent.exists())


if __name__ == '__main__':
    unittest.main()
