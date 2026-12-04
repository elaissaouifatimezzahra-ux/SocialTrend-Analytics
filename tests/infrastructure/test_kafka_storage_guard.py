"""Exercise refusal and first-initialization paths with a fake Kafka formatter.

These tests do not run Kafka and make no Docker changes. Pytest can discover them;
the standard library unittest runner requires no dependency installation.
"""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
BASH = os.environ.get("SOCIALTREND_TEST_BASH") or (
    r"C:\Program Files\Git\bin\bash.exe" if os.name == "nt" else shutil.which("bash")
)
CLUSTER = (ROOT / "infrastructure/kafka/cluster.id").read_text().strip()
SHELL = r'''
set -euo pipefail
formatter() {
    printf 'format\n' >> "$MOCK_CALLS"
    [[ "$*" == "format --cluster-id $MOCK_CLUSTER --config unused" ]] || return 90
    for directory in logs metadata; do
        mkdir "$MOCK_ROOT/$directory"
        printf 'version=1\ncluster.id=%s\nnode.id=1\ndirectory.id=%s\n' \
            "$MOCK_CLUSTER" "${directory}0000000000000000000000" | \
            sed -E 's/^(directory.id=)(.{22}).*/\1\2/' > "$MOCK_ROOT/$directory/meta.properties"
    done
    [[ "${MOCK_FAIL:-0}" == 0 ]]
}
export KAFKA_STORAGE_BIN=formatter
source "$1"
initialize_storage "$MOCK_ROOT" "$MOCK_CLUSTER" unused
'''


@unittest.skipUnless(BASH and Path(BASH).exists(), "Existing Bash required")
class KafkaStorageGuardTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="socialtrend-kafka-test-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.storage = self.root / "storage"
        self.storage.mkdir()
        self.calls = self.root / "calls"

    def guard(self, *, fail=False, cluster=CLUSTER):
        environment = dict(os.environ, MOCK_CALLS=self.calls.as_posix(),
                           MOCK_CLUSTER=cluster, MOCK_ROOT=self.storage.as_posix(),
                           MOCK_FAIL=str(int(fail)))
        result = subprocess.run(
            [BASH, "-c", SHELL, "--", (ROOT / "infrastructure/kafka/storage-guard.sh").as_posix()],
            env=environment, capture_output=True, text=True, timeout=10,
        )
        self.assertIn(result.returncode, (0, 1), result.stderr)
        return result

    def initialized(self):
        result = self.guard()
        self.assertEqual(result.returncode, 0, result.stderr)

    def refused_without_new_format(self):
        calls = self.calls.read_bytes() if self.calls.exists() else b""
        result = self.guard()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(self.calls.read_bytes() if self.calls.exists() else b"", calls)

    def test_initialize_once_and_preserve_metadata_and_records(self):
        self.initialized()
        record = self.storage / "logs/technical-record"
        record.write_bytes(b"technical-infrastructure-check\n")
        before = {p.relative_to(self.storage): p.read_bytes() for p in self.storage.rglob("*") if p.is_file()}
        self.initialized()
        after = {p.relative_to(self.storage): p.read_bytes() for p in self.storage.rglob("*") if p.is_file()}
        self.assertEqual(before, after)
        self.assertEqual(self.calls.read_text(), "format\n")

    def test_foreign_data_refused(self):
        (self.storage / "foreign").write_text("preserve")
        self.refused_without_new_format()

    def test_formatter_failure_cannot_be_retried_automatically(self):
        self.assertEqual(self.guard(fail=True).returncode, 1)
        self.assertFalse((self.storage / ".socialtrend-storage-ready").exists())
        self.refused_without_new_format()

    def test_foreign_cluster_refused(self):
        self.initialized()
        result = self.guard(cluster="0000000000000000000000")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(self.calls.read_text(), "format\n")

    def test_changed_node_identity_refused(self):
        self.initialized()
        path = self.storage / "logs/meta.properties"
        path.write_text(path.read_text().replace("node.id=1", "node.id=2"))
        self.refused_without_new_format()

    def test_missing_metadata_refused(self):
        self.initialized()
        (self.storage / "metadata/meta.properties").unlink()
        self.refused_without_new_format()

    def test_readiness_marker_alone_refused(self):
        (self.storage / ".socialtrend-storage-ready").write_text(CLUSTER + ":1\n")
        self.refused_without_new_format()

    def test_stale_initialization_lock_refused(self):
        (self.storage / ".socialtrend-init.lock").mkdir()
        self.refused_without_new_format()

    def test_invalid_cluster_refused(self):
        self.assertEqual(self.guard(cluster="invalid").returncode, 1)
        self.assertFalse(self.calls.exists())

    def test_duplicate_directory_identity_refused(self):
        self.initialized()
        content = (self.storage / "logs/meta.properties").read_bytes()
        (self.storage / "metadata/meta.properties").write_bytes(content)
        self.refused_without_new_format()


if __name__ == "__main__":
    unittest.main()
