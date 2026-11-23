import unittest
from pathlib import Path
from unittest.mock import patch
import deploy045 as deploy

TARGET = '45c46812029fc043e269b2f050e5031778d07ed7'

class Fake(deploy.Deployment):
    def __init__(self, phase='stop', result='timeout', stopping=TARGET, stop_error=False):
        self.oracle = True
        self.phase = phase
        self.record = {'old_pid': 1}
        self.data = Path('/unused')
        self.stopped = False
        self.result = result
        self.stopping = stopping
        self.stop_error = stop_error

    def show(self, key, unit=None):
        return {'MainPID': '0' if self.stopped else '1',
                'Result': self.result,
                'ActiveState': 'failed' if self.result == 'timeout' else 'inactive'}[key]

    def authenticated_inventory(self):
        return {self.stopping: 'stopping', 'other': 'running'}

    def control(self, action, unit=None):
        self.stopped = True
        if self.stop_error:
            raise deploy.subprocess.CalledProcessError(1, ['systemctl', 'stop'])

class StopPolicy(unittest.TestCase):
    def run_known(self, fake, reasons=None):
        state = {'ids': [TARGET, 'other'], 'manual': {TARGET: 'user_stopped'}}
        reasons = reasons or {TARGET: 'user_stopped', 'other': 'service_shutdown'}
        with patch.object(deploy, 'task_state', return_value=state), patch.object(deploy, 'read_json', return_value=reasons):
            fake.clean_stop()

    def test_known_old_timeout_is_explicitly_recorded(self):
        for error in [False, True]:
            fake = Fake(stop_error=error)
            self.run_known(fake)
            self.assertTrue(fake.record['old_stop_used_systemd_timeout'])
            self.assertFalse(fake.record['shutdown_intents_persisted'])
            self.assertTrue(fake.record['crash_recovery_required'])

    def test_success_remains_graceful(self):
        fake = Fake(result='success')
        self.run_known(fake)
        self.assertFalse(fake.record['old_stop_used_systemd_timeout'])

    def test_candidate_or_rollback_timeout_is_rejected(self):
        with self.assertRaises(deploy.GateFailure):
            self.run_known(Fake(phase='rollback'))

    def test_different_stuck_task_is_rejected_before_stop(self):
        fake = Fake(stopping='unexpected')
        with self.assertRaises(deploy.GateFailure):
            self.run_known(fake)
        self.assertFalse(fake.stopped)

    def test_missing_shutdown_intent_is_rejected(self):
        with self.assertRaises(deploy.GateFailure):
            self.run_known(Fake(result='success'), {TARGET: 'user_stopped'})

    def test_killed_join_may_leave_absent_service_reasons(self):
        fake = Fake()
        self.run_known(fake, {TARGET: 'user_stopped'})
        self.assertTrue(fake.record['crash_recovery_required'])

    def test_retry_without_stopping_tasks_uses_normal_stop(self):
        fake = Fake(result='success')
        fake.authenticated_inventory = lambda: {TARGET: 'stopped', 'other': 'running'}
        fake.clean_stop()
        self.assertFalse(fake.record['old_stop_used_systemd_timeout'])

if __name__ == '__main__':
    unittest.main()
