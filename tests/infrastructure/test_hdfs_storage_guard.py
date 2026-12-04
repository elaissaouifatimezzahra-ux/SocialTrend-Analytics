"""Destructive-path regression tests, without Docker or Hadoop processes.

The HDFS formatter and flock are doubles: these tests verify refusal/idempotence,
not Hadoop integration, Linux locking, healthchecks or container permissions.
Compatible with unittest and later Pytest discovery; no third-party package.
"""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
LIBRARY = ROOT / "infrastructure/hdfs/scripts/storage-guard.sh"
CLUSTER = "CID-socialtrend-a-hdfs"
BASH = os.environ.get("SOCIALTREND_TEST_BASH") or (
    r"C:\Program Files\Git\bin\bash.exe" if os.name == "nt" else shutil.which("bash")
)

MOCK_SHELL = r'''
set -euo pipefail
flock() { :; }
hdfs() {
    printf '%s\n' "$*" >> "$MOCK_CALLS"
    [[ "$*" == "namenode -format -nonInteractive -clusterid $MOCK_CLUSTER" ]] || return 98
    [[ "${MOCK_FAIL:-0}" != 1 ]] || return 17
    # Hadoop itself refuses any existing content without -force.
    if [[ -d "$MOCK_STATE/namespace" && -n $(find "$MOCK_STATE/namespace" -mindepth 1 -print -quit) ]]; then
        return 99
    fi
    mkdir -p "$MOCK_STATE/namespace/current"
    printf 'clusterID=%s\nstorageType=NAME_NODE\n' "$MOCK_CLUSTER" > "$MOCK_STATE/namespace/current/VERSION"
}
source "$1"
"$2" "$MOCK_STATE" "$MOCK_CLUSTER"
'''


@unittest.skipUnless(BASH and Path(BASH).exists(), "Existing Bash is required")
class StorageGuardTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="socialtrend-hdfs-test-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.storage = self.root / "storage"
        self.storage.mkdir()
        self.calls = self.root / "calls.txt"

    def run_guard(self, function="initialize_namenode", *, fail_format=False):
        environment = os.environ.copy()
        environment.update(
            HDFS_BIN="hdfs",
            MOCK_STATE=self.storage.as_posix(),
            MOCK_CALLS=self.calls.as_posix(),
            MOCK_CLUSTER=CLUSTER,
            MOCK_FAIL="1" if fail_format else "0",
        )
        result = subprocess.run(
            [BASH, "-c", MOCK_SHELL, "--", LIBRARY.as_posix(), function],
            env=environment, capture_output=True, text=True, timeout=10,
        )
        # An unavailable shell must not masquerade as a successful refusal test.
        self.assertIn(result.returncode, (0, 1), result.stderr)
        return result

    def metadata(self, cluster=CLUSTER, storage_type="NAME_NODE", *, namenode=True):
        current = self.storage / "namespace/current" if namenode else self.storage / "current"
        current.mkdir(parents=True, exist_ok=True)
        (current / "VERSION").write_text(
            f"clusterID={cluster}\nstorageType={storage_type}\n", encoding="utf-8", newline="\n"
        )

    def assert_no_format(self):
        self.assertFalse(self.calls.exists(), "Formatter must not be called")

    def test_empty_storage_formatted_once_and_preserved_on_restart(self):
        first = self.run_guard()
        self.assertEqual(first.returncode, 0, first.stderr)
        sentinel = self.storage / "namespace/current/fsimage-test"
        sentinel.write_bytes(b"technical-persistence-marker\n")
        before = (self.storage / "namespace/current/VERSION").read_bytes()
        second = self.run_guard()
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertEqual(len(self.calls.read_text().splitlines()), 1)
        self.assertEqual((self.storage / "namespace/current/VERSION").read_bytes(), before)
        self.assertEqual(sentinel.read_bytes(), b"technical-persistence-marker\n")

    def test_existing_valid_namespace_never_formatted(self):
        self.metadata()
        result = self.run_guard()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_no_format()

    def test_nonempty_unknown_volume_rejected(self):
        unknown = self.storage / "unknown"
        unknown.write_bytes(b"preserve")
        self.assertNotEqual(self.run_guard().returncode, 0)
        self.assertEqual(unknown.read_bytes(), b"preserve")
        self.assert_no_format()

    def test_partial_namespace_without_version_rejected(self):
        (self.storage / "namespace/current").mkdir(parents=True)
        self.assertNotEqual(self.run_guard().returncode, 0)
        self.assert_no_format()

    def test_foreign_cluster_rejected(self):
        self.metadata(cluster="CID-another-project")
        self.assertNotEqual(self.run_guard().returncode, 0)
        self.assert_no_format()

    def test_wrong_storage_type_rejected(self):
        self.metadata(storage_type="DATA_NODE")
        self.assertNotEqual(self.run_guard().returncode, 0)
        self.assert_no_format()

    def test_failed_format_never_retried_automatically(self):
        self.assertNotEqual(self.run_guard(fail_format=True).returncode, 0)
        self.assertTrue((self.storage / ".socialtrend-format-attempted").exists())
        self.assertNotEqual(self.run_guard().returncode, 0)
        self.assertEqual(len(self.calls.read_text().splitlines()), 1)

    def test_empty_datanode_never_formatted(self):
        result = self.run_guard("validate_datanode_storage")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_no_format()

    def test_existing_datanode_preserved(self):
        self.metadata(storage_type="DATA_NODE", namenode=False)
        result = self.run_guard("validate_datanode_storage")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_no_format()

    def test_foreign_datanode_rejected(self):
        self.metadata(cluster="CID-another-project", storage_type="DATA_NODE", namenode=False)
        self.assertNotEqual(self.run_guard("validate_datanode_storage").returncode, 0)
        self.assert_no_format()

    def test_partial_datanode_rejected(self):
        (self.storage / "current").mkdir()
        self.assertNotEqual(self.run_guard("validate_datanode_storage").returncode, 0)
        self.assert_no_format()


MOCK_LAKE_SHELL = r'''
set -euo pipefail
hdfs() {
    [[ "$HADOOP_HEAPSIZE_MAX" == 64 && "$HADOOP_HEAPSIZE_MIN" == 16 ]] || return 98
    if [[ "$1" == dfsadmin ]]; then
        printf 'Safe mode is %s\n' "$MOCK_SAFE_MODE"
        return 0
    fi
    [[ "$1" == dfs && "$4" == /socialtrend* ]] || return 98
    printf '%s\n' "$*" >> "$MOCK_CALLS"
    case "$2" in
        -mkdir) [[ "$3" == -p ]] || return 98; mkdir -p "$MOCK_LAKE$4" ;;
        -chown) [[ "$3" == hadoop:users ]] || return 98 ;;
        -chmod) [[ "$3" == 700 || "$3" == 750 ]] || return 98 ;;
        *) return 98 ;;
    esac
}
source "$1"
'''


@unittest.skipUnless(BASH and Path(BASH).exists(), "Existing Bash is required")
class LakeInitializationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="socialtrend-lake-test-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.lake = self.root / "lake"
        self.lake.mkdir()
        self.calls = self.root / "calls.txt"

    def initialize(self, safe_mode="OFF"):
        environment = os.environ.copy()
        environment.update(
            HDFS_BIN="hdfs", MOCK_LAKE=self.lake.as_posix(),
            MOCK_CALLS=self.calls.as_posix(), MOCK_SAFE_MODE=safe_mode,
        )
        result = subprocess.run(
            [BASH, "-c", MOCK_LAKE_SHELL, "--",
             (ROOT / "infrastructure/hdfs/scripts/init-lake.sh").as_posix()],
            env=environment, capture_output=True, text=True, timeout=10,
        )
        self.assertIn(result.returncode, (0, 1), result.stderr)
        return result

    def test_required_layout_created_and_existing_content_preserved(self):
        first = self.initialize()
        self.assertEqual(first.returncode, 0, first.stderr)
        required = (
            "bronze/posts", "silver/cleaned_posts", "silver/enriched_posts",
            "gold/trends", "gold/hashtags", "gold/sentiments", "gold/topics",
            "checkpoints", "rejected",
        )
        for directory in required:
            self.assertTrue((self.lake / "socialtrend" / directory).is_dir())
        sentinel = self.lake / "socialtrend/bronze/posts/technical-marker"
        sentinel.write_bytes(b"preserve-existing-technical-content\n")
        before = set(self.lake.rglob("*"))
        second = self.initialize()
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertEqual(set(self.lake.rglob("*")), before)
        self.assertEqual(sentinel.read_bytes(), b"preserve-existing-technical-content\n")

    def test_permissions_are_scoped_and_sensitive_paths_restricted(self):
        result = self.initialize()
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.calls.read_text().splitlines()
        self.assertIn("dfs -chmod 700 /socialtrend/checkpoints", calls)
        self.assertIn("dfs -chmod 700 /socialtrend/rejected", calls)
        self.assertIn("dfs -chmod 750 /socialtrend/bronze/posts", calls)
        self.assertFalse(any("777" in call or " -R " in call for call in calls))
        self.assertTrue(all(call.split()[-1].startswith("/socialtrend") for call in calls))

    def test_safe_mode_blocks_all_directory_writes(self):
        self.assertEqual(self.initialize(safe_mode="ON").returncode, 1)
        self.assertFalse(self.calls.exists())
        self.assertEqual(list(self.lake.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
