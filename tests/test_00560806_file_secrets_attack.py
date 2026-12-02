import os
import subprocess
import sys
import tempfile
import unittest

DSN = os.environ.get("SOV_AGILE_TEST_DSN")


def _env(extra):
    env = {key: os.environ[key] for key in ("PATH", "HOME", "PYTHONPATH", "SYSTEMROOT") if key in os.environ}
    env.update(extra)
    return env


def _run(args, env, data=""):
    return subprocess.run([sys.executable, "-W", "error", "-m", "sov_agile", *args], input=data, capture_output=True, text=True, timeout=60, env=env)


def _write(path, content, mode):
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(content)
    os.chmod(path, mode)


@unittest.skipUnless(DSN, "SOV_AGILE_TEST_DSN not set")
class FileSecretsAttackTests(unittest.TestCase):
    def test_cli_dsn_flag_and_env_var_secrets_refused_fail_closed(self):
        proc = _run(["doctor", "--dsn", DSN], _env({}))
        self.assertNotEqual(proc.returncode, 0)
        lowered = proc.stderr.lower()
        self.assertTrue("dsn_cli_flag_forbidden" in lowered or "dsn-file" in lowered, proc.stderr)
        proc = _run(["doctor"], _env({"SOV_AGILE_DATABASE_URL": DSN}))
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("environment", proc.stderr.lower())
        proc = _run(["mcp", "--url", "http://127.0.0.1:1"], _env({"SOV_AGILE_MCP_TOKEN": "some-secret-token-1234"}))
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("environment", proc.stderr.lower())

    def test_insecure_mode_and_symlink_secret_files_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = []
            for name, mode in (("dsn644", 0o644), ("dsn640", 0o640)):
                path = os.path.join(tmp, name)
                _write(path, DSN, mode)
                paths.append(path)
            target = os.path.join(tmp, "dsn-target")
            _write(target, DSN, 0o400)
            link = os.path.join(tmp, "dsn-link")
            os.symlink(target, link)
            paths.append(link)
            for path in paths:
                proc = _run(["doctor", "--dsn-file", path], _env({}))
                self.assertNotEqual(proc.returncode, 0)
                lowered = proc.stderr.lower()
                self.assertTrue("insecure mode" in lowered or "symlink" in lowered or "permission" in lowered, proc.stderr)

    def test_0400_dsn_file_and_systemd_credentials_directory_succeed(self):
        with tempfile.TemporaryDirectory() as tmp:
            dsn_path = os.path.join(tmp, "dsn")
            _write(dsn_path, DSN, 0o400)
            proc = _run(["doctor", "--dsn-file", dsn_path], _env({}))
            self.assertEqual(proc.returncode, 0, proc.stderr)
            cred_dir = os.path.join(tmp, "credentials")
            os.mkdir(cred_dir)
            os.chmod(cred_dir, 0o700)
            _write(os.path.join(cred_dir, "sov_agile_database_url"), DSN, 0o400)
            proc = _run(["doctor"], _env({"CREDENTIALS_DIRECTORY": cred_dir}))
            self.assertEqual(proc.returncode, 0, proc.stderr)


if __name__ == "__main__":
    unittest.main()
