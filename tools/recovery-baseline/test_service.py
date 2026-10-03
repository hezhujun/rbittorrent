import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('recovery_service', Path(__file__).with_name('service.py'))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class ServiceProbeTests(unittest.TestCase):
    def fixture(self):
        return dict(identity='a' * 40, kind='v1', expected_valid=[True, False],
                    pieces=2, bytes=20, payload_bytes=20, piece_kib=16)

    def manifest(self):
        return dict(piece_lengths=[12, 8])

    def snapshot(self):
        return dict(id='a' * 40, totalBytes=20, downloadedBytes=20, uploadedBytes=17,
                    leftBytes=8, verifiedPieces=1, selectedPieces=2, connectedPeers=0,
                    downloadBytesPerSecond=0, uploadBytesPerSecond=0, status='running')

    def test_progress_uses_verified_bytes_not_cumulative_downloaded(self):
        module.validate_progress(self.snapshot(), self.fixture(), self.manifest())
        for key, wrong in [('leftBytes', 0), ('verifiedPieces', 2), ('selectedPieces', 1),
                           ('downloadedBytes', 12), ('uploadedBytes', 0), ('connectedPeers', 1),
                           ('downloadBytesPerSecond', 1), ('totalBytes', 19), ('id', 'other')]:
            row = self.snapshot(); row[key] = wrong
            with self.subTest(key=key), self.assertRaises(ValueError):
                module.validate_progress(row, self.fixture(), self.manifest())
        row = self.snapshot(); row['verifiedPieces'] = True
        with self.assertRaises(ValueError):
            module.validate_progress(row, self.fixture(), self.manifest())

    def test_namespace_rejects_host_routes_and_extra_interfaces(self):
        module.validate_namespace('net:[2]', 'net:[1]', ['lo'], [], True)
        for values in [('net:[1]', 'net:[1]', ['lo'], [], True),
                       ('net:[2]', 'net:[1]', ['lo', 'eth0'], [], True),
                       ('net:[2]', 'net:[1]', ['lo'], ['eth0'], True),
                       ('net:[2]', 'net:[1]', ['lo'], [], False)]:
            with self.subTest(values=values), self.assertRaises(ValueError):
                module.validate_namespace(*values)

    def test_namespace_fd_proves_isolation_when_pid1_readlink_is_denied(self):
        from types import SimpleNamespace
        def readlink(path):
            if path == '/proc/1/ns/net':
                raise PermissionError('rootless namespace')
            return 'net:[100]' if path == '/proc/self/ns/net' else 'net:[101]'
        info = SimpleNamespace(st_mode=module.stat.S_IFREG, st_ino=101, st_dev=4)
        with patch.object(module.os, 'readlink', side_effect=readlink), patch.object(module.os, 'fstat', return_value=info), patch.object(module.fcntl, 'ioctl', return_value=0x40000000):
            proof = module.namespace_proof(42)
        self.assertEqual(proof['host_netns'], 'net:[101]')
        self.assertEqual(proof['init_netns_error'], 'PermissionError')
        self.assertIsNone(proof['init_netns'])

    def test_inherited_fd_is_closed_before_any_fixture_or_rust_child(self):
        import os
        import sys
        for proof_error in (None, PermissionError('invalid inherited proof')):
            reader, writer = os.pipe()
            try:
                arguments = ['--host-netns-fd', str(reader), '--binary', sys.executable,
                             '--fixture-binary', sys.executable, '--output', '/tmp/unused-recovery-proof']
                with patch.object(module, 'namespace_preflight', return_value={}, side_effect=proof_error), patch.object(module, 'create_output', side_effect=RuntimeError('stop before any launch')), self.assertRaises((RuntimeError, PermissionError)):
                    module.main(arguments)
                with self.assertRaises(OSError):
                    os.fstat(reader)
            finally:
                os.close(writer)
                try:
                    os.close(reader)
                except OSError:
                    pass

    def test_namespace_fd_rejects_same_host_wrong_inode_and_non_netns(self):
        from types import SimpleNamespace
        info = SimpleNamespace(st_mode=module.stat.S_IFREG, st_ino=101, st_dev=4)
        for current, inherited, inode, kind in [('net:[101]', 'net:[101]', 101, 0x40000000),
                                               ('net:[100]', 'net:[101]', 999, 0x40000000),
                                               ('net:[100]', 'net:[101]', 101, 0x20000),
                                               ('net:[100]', '/tmp/not-a-namespace', 101, 0x40000000)]:
            info.st_ino = inode
            def link(path):
                return current if path == '/proc/self/ns/net' else inherited
            with self.subTest(current=current, inode=inode, kind=kind), patch.object(module.os, 'readlink', side_effect=link), patch.object(module.os, 'fstat', return_value=info), patch.object(module.fcntl, 'ioctl', return_value=kind), self.assertRaises(ValueError):
                module.namespace_proof(42)
        with self.assertRaises(ValueError):
            module.namespace_proof(None)

    def test_http_trace_redacts_request_response_and_cookie_without_losing_status(self):
        with tempfile.TemporaryDirectory() as root:
            trace = module.HttpTrace(Path(root) / 'http.jsonl', '127.0.0.1', 43210, 'random-pass')
            response = type('Response', (), {
                'status': 200,
                'getheaders': lambda self: [('Set-Cookie', 'session=random-token; HttpOnly')],
                'read': lambda self, size: b'{"token":"random-token","expiresInSeconds":3600}',
            })()
            connection = type('Connection', (), {
                'request': lambda *args, **kwargs: None,
                'getresponse': lambda self: response,
                'close': lambda self: None,
            })()
            with patch.object(module.http.client, 'HTTPConnection', return_value=connection):
                code, value = trace.request('/api/v1/auth/login', 'POST', {'password': 'random-pass'}, authenticated=False)
            self.assertEqual(code, 200); self.assertEqual(value['token'], 'random-token')
            raw = trace.path.read_text()
            self.assertNotIn('random-pass', raw); self.assertNotIn('random-token', raw)
            row = json.loads(raw)
            self.assertEqual(row['response']['status'], 200)
            self.assertIn('REDACTED', row['request']['body_utf8'])
            self.assertIn('REDACTED', row['response']['body_utf8'])
            self.assertGreater(row['elapsed_ns'], 0)

    def test_http_transport_error_is_recorded_and_connection_closed(self):
        with tempfile.TemporaryDirectory() as root:
            trace = module.HttpTrace(Path(root) / 'http.jsonl', '127.0.0.1', 43210, 'secret')
            from unittest.mock import Mock
            connection = Mock(); connection.request.side_effect = TimeoutError('secret')
            with patch.object(module.http.client, 'HTTPConnection', return_value=connection), self.assertRaises(TimeoutError):
                trace.request('/api/v1/startup')
            connection.close.assert_called_once()
            row = json.loads(trace.path.read_text())
            self.assertEqual(row['transport_error'], 'TimeoutError')
            self.assertNotIn('secret', trace.path.read_text())

    def test_redirects_are_returned_without_following_other_hosts(self):
        with tempfile.TemporaryDirectory() as root:
            trace = module.HttpTrace(Path(root) / 'http.jsonl', '127.0.0.1', 43210, 'secret')
            from unittest.mock import Mock
            response = Mock(status=302); response.read.return_value = b''
            response.getheaders.return_value = [('Location', 'http://example.invalid/')]
            connection = Mock(); connection.getresponse.return_value = response
            with patch.object(module.http.client, 'HTTPConnection', return_value=connection) as factory:
                self.assertEqual(trace.request('/api/v1/health')[0], 302)
            factory.assert_called_once()

    def test_no_network_metainfo_requires_private_loopback_only_and_no_seed_urls(self):
        encoded = b'd8:announce25:http://127.0.0.1:9/unused4:infod7:privatei1eee'
        module.validate_metainfo(encoded)
        for bad in [encoded.replace(b'privatei1e', b'privatei0e'),
                    encoded.replace(b'127.0.0.1', b'127.0.0.2'),
                    b'd8:announce25:http://127.0.0.1:9/unused8:url-list0:4:infod7:privatei1eee',
                    encoded + b'extra']:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                module.validate_metainfo(bad)

    def test_startup_requires_one_completed_scan_without_failure(self):
        good = dict(phase='ready', total=1, completed=1, failed=0, currentTaskId=None, queuedTaskIds=[])
        module.validate_startup(good, 1)
        for key, value in [('phase', 'recovering'), ('total', 0), ('completed', 0), ('failed', 1),
                           ('currentTaskId', 'x'), ('queuedTaskIds', ['x'])]:
            bad = dict(good); bad[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                module.validate_startup(bad, 1)
        module.validate_startup(dict(good, total=0, completed=0), 0)

    def test_durable_shutdown_and_checkpoint_evidence_are_recorded(self):
        with tempfile.TemporaryDirectory() as root:
            download = Path(root); state = download / '.rbittorrent'; state.mkdir()
            (state / 'files.json').write_text('{}')
            (download / 'file-0.bin.rbittorrent').write_text('{}')
            identity = self.fixture()['identity']
            (state / 'task-stop-reasons.json').write_text(json.dumps({identity: 'service_shutdown'}))
            evidence = module.checkpoint_snapshot(download, identity)
            self.assertEqual(len(evidence['sha256']), 2)
            (state / 'task-stop-reasons.json').write_text(json.dumps({identity: 'user_stopped'}))
            with self.assertRaises(ValueError):
                module.checkpoint_snapshot(download, identity)

    def test_second_scan_v1_claims_and_v2_inventory_are_distinct(self):
        def log(fixture, considered, verified):
            fields = dict(schema=1, backend='v2' if fixture['kind'] == 'v2' else 'v1',
                          task_id=fixture['identity'], operation='resume_v2' if fixture['kind'] == 'v2' else 'add_file',
                          outcome='ok', elapsed_ns=10, pieces_considered=considered, pieces_read=considered,
                          pieces_verified=verified, pieces_invalid=considered-verified, bytes_read=0,
                          open_attempts=considered, opens=considered, read_attempts=considered,
                          read_errors=0, checkpoint_attempts=1, checkpoint_writes=1)
            fields.update(dict.fromkeys(module.runner.PHASES, 1))
            return 'DEBUG rbittorrent::recovery_timing: recovery timing ' + ' '.join('{}={}'.format(k,v) for k,v in fields.items())
        for kind, considered in [('v1', 1), ('hybrid', 1), ('v2', 2)]:
            fixture = dict(self.fixture(), kind=kind)
            event = module.parse_service_event(log(fixture, considered, 1), fixture, 100, generation=2)
            self.assertEqual(event['pieces_considered'], considered)
            with self.assertRaises(ValueError):
                module.parse_service_event(log(fixture, 3-considered, 1), fixture, 100, generation=2)

    def test_fd_disappearance_is_recorded_without_masking_permission_errors(self):
        import errno
        for error, valid in [(FileNotFoundError(errno.ENOENT, 'gone'), True),
                             (ProcessLookupError(errno.ESRCH, 'gone'), True),
                             (PermissionError(errno.EACCES, 'denied'), False)]:
            with self.subTest(error=type(error).__name__), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                with patch.object(module.Path, 'iterdir', side_effect=[iter([root/'fd']), error]):
                    sampler = module.FdSampler(987654321, root)
                    sampler.thread.join(timeout=1)
                    self.assertFalse(sampler.thread.is_alive())
                    sampler.stop_sampling()
                with patch.object(module.os, 'stat', side_effect=FileNotFoundError(errno.ENOENT, 'gone')):
                    result = sampler.finish()
                self.assertEqual(result['valid'], valid)
                detail = result['disappearance'] if valid else result['error']
                self.assertEqual(detail['type'], type(error).__name__)
                self.assertEqual(detail['errno'], error.errno)
                self.assertGreater(detail['observed_monotonic_ns'], 0)
                receipts = [json.loads(line) for line in (root/'fd-sampler.jsonl').read_text().splitlines()]
                self.assertEqual([row['event'] for row in receipts], ['sampler_ended','stop_and_join','post_reap_check'])
                self.assertEqual(receipts[-1]['valid'], valid)

    def assert_receipt_write_failure_reaches_owner(self, sample_error):
        import errno
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary); receipts = []; escaped = []
            def append(path, value):
                if value['event'] == 'sampler_ended':
                    raise OSError(errno.ENOSPC, 'synthetic receipt full')
                receipts.append(value)
            with patch.object(module.Path, 'iterdir', side_effect=[iter([root/'fd']), sample_error]), patch.object(module.runner, 'append_json', side_effect=append), patch.object(module.threading, 'excepthook', side_effect=lambda args: escaped.append(type(args.exc_value).__name__)):
                sampler = module.FdSampler(987654321, root)
                sampler.thread.join(timeout=1)
                self.assertFalse(sampler.thread.is_alive())
                sampler.stop_sampling()
                with patch.object(module.os, 'stat', side_effect=FileNotFoundError(errno.ENOENT, 'gone')):
                    result = sampler.finish()
            self.assertFalse(result['valid'], 'receipt failure must invalidate successful samples/reap')
            self.assertEqual(result['error']['stage'], 'sampler_ended_receipt')
            self.assertEqual(result['error']['type'], 'OSError')
            self.assertEqual(result['error']['errno'], errno.ENOSPC)
            self.assertGreater(result['error']['observed_monotonic_ns'], 0)
            self.assertEqual(result['termination'], 'sampling_error')
            self.assertEqual(escaped, [], 'receipt write failure must reach owner, not escape thread')
            self.assertEqual([row['event'] for row in receipts], ['stop_and_join', 'post_reap_check'])
            self.assertEqual(receipts[0]['error'], result['error'])
            self.assertEqual(receipts[1]['error'], result['error'])
            return result

    def test_receipt_write_failure_invalidates_successful_sampling(self):
        import errno
        result = self.assert_receipt_write_failure_reaches_owner(FileNotFoundError(errno.ENOENT, 'gone'))
        self.assertEqual(result['samples'], 1)
        self.assertTrue(result['process_fd_directory_absent_after_reap'])
        self.assertEqual(result['disappearance']['errno'], errno.ENOENT)
        self.assertNotIn('sampling_error', result['error'])

    def test_receipt_write_failure_preserves_original_sampling_error(self):
        import errno
        result = self.assert_receipt_write_failure_reaches_owner(PermissionError(errno.EACCES, 'denied'))
        self.assertEqual(result['error']['sampling_error']['type'], 'PermissionError')
        self.assertEqual(result['error']['sampling_error']['errno'], errno.EACCES)

    def test_post_reap_permission_error_is_not_treated_as_fd_release(self):
        import errno
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with patch.object(module.Path, 'iterdir', side_effect=[iter([root/'fd']), FileNotFoundError(errno.ENOENT, 'gone')]):
                sampler = module.FdSampler(987654321, root)
                sampler.thread.join(timeout=1); sampler.stop_sampling()
            with patch.object(module.os, 'stat', side_effect=PermissionError(errno.EACCES, 'denied')):
                result = sampler.finish()
            self.assertFalse(result['valid'])
            self.assertFalse(result['process_fd_directory_absent_after_reap'])
            self.assertEqual(result['release_check_error']['errno'], errno.EACCES)

    def test_sampling_is_stopped_before_signal_even_when_http_probe_fails(self):
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary);proc=Mock(pid=54321);sampler=Mock();events=[]
            sampler.stop_sampling.side_effect=lambda: events.append('sampling_stop') or {}
            sampler.finish.side_effect=lambda: events.append('release_check') or dict(valid=True)
            def stop(proc):
                events.append('signal_and_reap')
                return dict(returncode=0, forced_kill=False, reaped=True)
            with patch.object(module.subprocess, 'Popen', return_value=proc), patch.object(module, 'FdSampler', return_value=sampler), patch.object(module, 'wait_for', side_effect=RuntimeError('HTTP boundary failed')), patch.object(module, 'stop_process', side_effect=stop):
                with self.assertRaises(RuntimeError):
                    module.launch(Path('/unused/service'), root/'launch', self.fixture(), self.manifest(), root, 'secret', 1, 1)
            self.assertEqual(events, ['sampling_stop','signal_and_reap','release_check'])
            self.assertTrue(json.loads((root/'launch/result.json').read_text())['fd']['valid'])

    def test_sampler_initialization_error_still_reaps_started_service(self):
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary); proc = Mock(pid=54321)
            with patch.object(module.subprocess, 'Popen', return_value=proc), patch.object(module, 'FdSampler', side_effect=RuntimeError('sampler construction failed')), patch.object(module, 'stop_process', return_value=dict(returncode=0, forced_kill=False, reaped=True)) as stop:
                with self.assertRaises(RuntimeError):
                    module.launch(Path('/unused/service'), root / 'launch', self.fixture(), self.manifest(), root, 'secret', 1, 1)
            stop.assert_called_once_with(proc)
            result = json.loads((root / 'launch/result.json').read_text())
            self.assertTrue(result['process']['reaped'])
            self.assertIn('sampler construction failed', result['failure'])

    def test_shutdown_timeout_escalates_and_reaps_owned_process(self):
        from unittest.mock import Mock
        import subprocess
        proc = Mock(pid=12345, returncode=-9)
        proc.poll.side_effect = [None, -9]
        with patch.object(module.os, 'killpg') as kill, patch.object(module.cancellation, 'wait_for_exit', side_effect=subprocess.TimeoutExpired('service', 15)):
            result = module.stop_process(proc)
        self.assertTrue(result['forced_kill']); self.assertTrue(result['reaped'])
        self.assertEqual([call.args[1] for call in kill.call_args_list], [module.signal.SIGTERM, module.signal.SIGKILL])
        proc.wait.assert_called_once_with(timeout=5)

    def test_unexpected_login_error_token_is_also_redacted(self):
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as root:
            trace = module.HttpTrace(Path(root) / 'http.jsonl', '127.0.0.1', 43210, 'secret')
            response = Mock(status=401); response.read.return_value = b'{"token":"untracked-token","password":"other-secret"}'
            response.getheaders.return_value = []
            connection = Mock(); connection.getresponse.return_value = response
            with patch.object(module.http.client, 'HTTPConnection', return_value=connection):
                self.assertEqual(trace.request('/api/v1/auth/login', authenticated=False)[0], 401)
            raw = trace.path.read_text()
            self.assertNotIn('untracked-token', raw); self.assertNotIn('other-secret', raw)

    def test_output_cannot_reuse_existing_directory(self):
        with tempfile.TemporaryDirectory() as root, self.assertRaises(FileExistsError):
            module.create_output(Path(root))

    def test_options_are_python38_safe_and_bounded(self):
        args = module.parse_args(['--host-netns-fd', '3', '--binary', '/bin/true', '--fixture-binary', '/bin/true', '--output', '/tmp/new'])
        self.assertEqual(args.mib, 64); self.assertEqual(args.conditions, ['complete', 'corrupt', 'missing'])
        for option, value in [('--mib', '0'), ('--mib', '4096'), ('--timeout', '0'), ('--piece-kib', '17')]:
            import contextlib
            import io
            with self.subTest(option=option), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                module.parse_args(['--host-netns-fd', '3', '--binary', '/bin/true', '--fixture-binary', '/bin/true', '--output', '/tmp/new', option, value])


if __name__ == '__main__':
    unittest.main()
