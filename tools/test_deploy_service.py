"""Offline installer checks; every invocation renders only, never installs."""
import pathlib
import subprocess
import unittest


SCRIPT = pathlib.Path(__file__).resolve().with_name("deploy-service.sh")


class DeploymentTests(unittest.TestCase):
    def render(self, *args):
        return subprocess.run(
            ["bash", str(SCRIPT), "--dry-run", *args],
            capture_output=True, text=True, check=False,
        )

    def test_shell_syntax(self):
        subprocess.run(["bash", "-n", str(SCRIPT)], check=True)

    def test_defaults_keep_api_local_and_shutdown_graceful(self):
        result = self.render("--binary", "/does-not-exist")
        self.assertEqual(result.returncode, 0, result.stderr)
        for expected in (
            "User=rbittorrent", "--listen 127.0.0.1:3000",
            "--dht-listen 0.0.0.0:6881", "KillSignal=SIGINT",
            "TimeoutStopSec=90", "UMask=0077", "ProtectSystem=strict",
            "ReadWritePaths=/var/lib/rbittorrent",
            "Environment=RUST_LOG=rbittorrent=debug,rbittorrent_service=debug",
        ):
            self.assertIn(expected, result.stdout)

    def test_custom_paths_and_decimal_ports(self):
        result = self.render(
            "--data-dir", "/srv/torrents", "--http-port", "03000",
            "--dht-port", "16881", "--no-start",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--listen 127.0.0.1:3000", result.stdout)
        self.assertIn("--dht-listen 0.0.0.0:16881", result.stdout)
        self.assertIn("WorkingDirectory=/srv/torrents", result.stdout)
        self.assertIn("ReadWritePaths=/srv/torrents", result.stdout)

    def test_rejects_unsafe_or_nonpersistent_paths(self):
        for path in (
            "/", "relative", "/srv/../etc", "/srv/./data", "/srv//data",
            "/srv/data/", "/srv/a b", "/srv/%n", "/srv/$HOME",
            "/srv/data\nUser=root", "/tmp/data", "/run/data", "/var/tmp/data",
            "/etc/data", "/usr/data", "/opt/rbittorrent/data",
        ):
            with self.subTest(path=path):
                result = self.render("--data-dir", path)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")

    def test_rejects_invalid_ports_and_options(self):
        for option in ("--http-port", "--dht-port"):
            for port in ("0", "1023", "65536", "-1", "abc", "1.5", "3000\n"):
                with self.subTest(option=option, port=port):
                    self.assertNotEqual(self.render(option, port).returncode, 0)
        for option in ("--binary", "--data-dir", "--http-port", "--dht-port", "--unknown"):
            with self.subTest(option=option):
                self.assertNotEqual(self.render(option).returncode, 0)


if __name__ == "__main__":
    unittest.main()
