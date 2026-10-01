import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('api_contract_tool', Path(__file__).with_name('check-api-contracts.py'))
tool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)

class ContractToolTests(unittest.TestCase):
    def test_default_is_read_only_and_clears_external_candidate_override(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(tool, 'run') as run, patch.dict(tool.os.environ, {'RBITTORRENT_API_CONTRACT_INPUT': 'bad.json', 'RBITTORRENT_API_CONTRACT_OUTPUT':'bypass.json'}):
                tool.check(root)
            self.assertEqual(len(run.call_args_list), 2)
            self.assertNotIn('RBITTORRENT_API_CONTRACT_INPUT', run.call_args_list[1].args[2])
            self.assertNotIn('--ignored', run.call_args_list[0].args[0])
            self.assertEqual(list(root.iterdir()), [])

    def update_with(self, accept):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); target=root/tool.FIXTURE
            target.parent.mkdir(parents=True); target.write_text('old fixture\n')
            calls=[]
            def invoke(command, cwd, env):
                calls.append(command)
                if command[0]=='cargo' and '--ignored' in command:
                    Path(env['RBITTORRENT_API_CONTRACT_OUTPUT']).write_text('new actual response\n')
                if command[0]=='npm' and not accept:
                    raise subprocess.CalledProcessError(1, command)
            with patch.object(tool,'run',side_effect=invoke):
                if accept: tool.check(root,True)
                else:
                    with self.assertRaises(subprocess.CalledProcessError): tool.check(root,True)
            self.assertEqual(target.read_text(), 'new actual response\n' if accept else 'old fixture\n')
            self.assertEqual(len(calls),3 if accept else 2)
            self.assertIn('--exact',calls[0])
    def test_frontend_rejection_never_rewrites_fixture(self): self.update_with(False)
    def test_explicit_update_validates_before_replace_then_rechecks_rust(self): self.update_with(True)
    def test_rust_drift_stops_before_frontend(self):
        with patch.object(tool,'run',side_effect=subprocess.CalledProcessError(1,['cargo'])) as run:
            with self.assertRaises(subprocess.CalledProcessError): tool.check(Path('/unused'))
            self.assertEqual(run.call_count,1)

if __name__=='__main__': unittest.main()
