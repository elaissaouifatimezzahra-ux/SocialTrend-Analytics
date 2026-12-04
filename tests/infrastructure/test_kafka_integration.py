"""Opt-in real Kafka checks. No image pull, volume removal or HDFS lifecycle.

SOCIALTREND_KAFKA_INTEGRATION=1 enables broker checks and three technical records.
SOCIALTREND_KAFKA_LIFECYCLE=1 additionally authorizes stop/start of Kafka ONLY.
Run against the dedicated, already started socialtrend-a project. No dependencies.
"""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
import unittest
import uuid


ROOT = Path(__file__).resolve().parents[2]
CONTAINER = "socialtrend-a-kafka-1"
TOPIC = "socialtrend.raw.posts"
CLI_ENV = ["-e", "KAFKA_HEAP_OPTS=-Xms16m -Xmx64m", "-e",
           "KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=file:/opt/socialtrend-kafka/log4j2-cli.properties"]
COMPOSE = ["docker", "compose", "-f", str(ROOT / "infrastructure/compose.yaml"), "--profile", "kafka"]


def command(arguments, *, data=None, timeout=60):
    result = subprocess.run(arguments, input=data, capture_output=True, text=True,
                            encoding="utf-8", errors="replace", timeout=timeout, cwd=ROOT)
    if result.returncode:
        raise AssertionError(f"Command failed ({result.returncode}): {arguments}\n{result.stdout}\n{result.stderr}")
    return result.stdout


def execute(*arguments, data=None, timeout=60):
    return command(["docker", "exec", "-i", *CLI_ENV, CONTAINER, *arguments], data=data, timeout=timeout)


def tool(name, *arguments, data=None):
    return execute("/opt/kafka/bin/" + name + ".sh", "--bootstrap-server", "kafka:9092", *arguments, data=data)


@unittest.skipUnless(os.environ.get("SOCIALTREND_KAFKA_INTEGRATION") == "1", "Explicit opt-in required")
class KafkaIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Resume a blocked lifecycle check without rewriting the technical records.
        previous = os.environ.get("SOCIALTREND_KAFKA_RESUME_EVIDENCE")
        cls.evidence = json.loads(Path(previous).read_text(encoding="utf-8")) if previous else {}

    @classmethod
    def tearDownClass(cls):
        path = os.environ.get("SOCIALTREND_KAFKA_EVIDENCE")
        if path:
            Path(path).write_text(json.dumps(cls.evidence, ensure_ascii=False, indent=2), encoding="utf-8")

    def inspection(self):
        return json.loads(command(["docker", "inspect", CONTAINER]))[0]

    def test_01_compose_and_runtime_isolation(self):
        rendered = json.loads(command([*COMPOSE, "config", "--format", "json"]))
        service = rendered["services"]["kafka"]
        self.assertFalse(service.get("ports"))
        self.assertEqual(set(service["networks"]), {"backend"})
        self.assertTrue(rendered["networks"]["backend"]["internal"])
        actual = self.inspection()
        self.assertFalse(actual["HostConfig"]["Privileged"])
        self.assertTrue(actual["HostConfig"]["ReadonlyRootfs"])
        self.assertEqual(actual["Config"]["User"], "1000:1000")
        self.assertFalse(actual["HostConfig"].get("PortBindings"))
        self.assertEqual(actual["HostConfig"]["Memory"], 768 * 1024**2)
        self.assertEqual(actual["HostConfig"]["NanoCpus"], 1_000_000_000)
        self.assertEqual(set(actual["NetworkSettings"]["Networks"]), {"socialtrend-a_backend"})
        volumes = [m for m in actual["Mounts"] if m["Type"] == "volume"]
        self.assertEqual([v["Name"] for v in volumes], ["socialtrend-a_kafka-data"])
        self.assertEqual(actual["State"]["Health"]["Status"], "healthy")
        self.evidence["isolation"] = "PASS"

    def test_02_effective_versions_and_jvm(self):
        self.assertEqual(execute("/opt/kafka/bin/kafka-topics.sh", "--version").strip(), "4.3.2")
        java = execute("/bin/bash", "-c", "java -version 2>&1")
        self.assertIn("Temurin-21.0.12.1+1", java)
        process = execute("cat", "/proc/1/cmdline")
        self.assertTrue(process.startswith("/opt/java/openjdk/bin/java\0"))
        for flag in ("-Xmx384m", "-XX:MaxDirectMemorySize=128m", "-XX:-UseBASE64Intrinsics"):
            self.assertIn(flag, process)
        self.evidence["versions"] = {"kafka": "4.3.2", "java": java.strip()}

    def test_07_quorum_and_recognized_properties(self):
        quorum = tool("kafka-metadata-quorum", "describe", "--status")
        cluster = (ROOT / "infrastructure/kafka/cluster.id").read_text().strip()
        self.assertIn(cluster, quorum)
        self.assertRegex(quorum, r"LeaderId:\s+1\b")
        configs = tool("kafka-configs", "--entity-type", "brokers", "--entity-name", "1", "--describe", "--all")
        for line in (ROOT / "infrastructure/kafka/server.properties").read_text().splitlines():
            if line and not line.startswith("#"):
                key, value = line.split("=", 1)
                self.assertRegex(configs, rf"(?m)^\s*{re.escape(key)}=", f"Unrecognized: {key}")
                # Config descriptions normalize list/listener values; numeric and boolean values are exact.
                if value.isdigit() or value in ("true", "false"):
                    self.assertRegex(configs, rf"(?m)^\s*{re.escape(key)}={value}(?:\s|$)")
        self.evidence["quorum"] = quorum
        self.evidence["broker_configs"] = configs

    def test_04_topic_initialization_is_idempotent(self):
        for _ in range(2):
            description = execute("/bin/bash", "/opt/socialtrend-kafka/init-topics.sh")
            self.assertIn("PartitionCount: 2", description)
            self.assertIn("ReplicationFactor: 1", description)
        self.evidence["topic"] = description

    def test_05_production_offsets_and_resume(self):
        group = "socialtrend-infra-" + uuid.uuid4().hex
        messages = [f"infra-check:{group}:{number}" for number in range(3)]
        # Seed ONLY this new group at current end offsets; never reset an existing group.
        baseline = tool("kafka-consumer-groups", "--group", group, "--topic", TOPIC,
                        "--reset-offsets", "--to-latest", "--execute")
        self.assertEqual(len(re.findall(rf"{re.escape(TOPIC)}\s+[01]\s+\d+", baseline)), 2)
        received = []
        for batch in (messages[:2], messages[2:]):
            tool("kafka-console-producer", "--topic", TOPIC, "--sync",
                 "--command-property", "acks=all", "--command-property", "enable.idempotence=true",
                 "--command-property", "max.request.size=32768", data="\n".join(batch) + "\n")
            output = tool("kafka-console-consumer", "--topic", TOPIC, "--group", group,
                          "--max-messages", str(len(batch)), "--timeout-ms", "20000",
                          "--command-property", "group.protocol=classic",
                          "--command-property", "enable.auto.commit=true",
                          "--command-property", "auto.commit.interval.ms=100")
            actual = output.splitlines()
            self.assertCountEqual(actual, batch)
            received.extend(actual)
            offsets = tool("kafka-consumer-groups", "--group", group, "--describe")
            rows = [line.split() for line in offsets.splitlines() if TOPIC in line]
            self.assertEqual(len(rows), 2, offsets)
            self.assertTrue(all(row[3] == row[4] and row[5] == "0" for row in rows), offsets)
        self.assertCountEqual(received, messages)
        end = tool("kafka-get-offsets", "--topic", TOPIC, "--time", "-1")
        self.evidence["messages"] = messages
        self.evidence["messages_sha256"] = hashlib.sha256(("\n".join(sorted(messages)) + "\n").encode()).hexdigest()
        self.evidence["group"] = group
        self.evidence["group_offsets"] = offsets
        self.evidence["start_offsets"] = {int(p): int(o) for p, o in re.findall(rf"{re.escape(TOPIC)}\s+([01])\s+(\d+)", baseline)}
        self.evidence["end_offsets"] = {int(p): int(o) for p, o in re.findall(rf"{re.escape(TOPIC)}:([01]):(\d+)", end)}

    @unittest.skipUnless(os.environ.get("SOCIALTREND_KAFKA_LIFECYCLE") == "1", "Kafka stop/start opt-in required")
    def test_06_graceful_restart_and_persistence(self):
        self.assertIn("messages", self.evidence, "Run the full class before lifecycle checks")
        metadata_command = ("/bin/bash", "-c", "sha256sum /var/lib/kafka/data/{logs,metadata}/meta.properties /var/lib/kafka/data/.socialtrend-storage-ready")
        before = execute(*metadata_command)
        self.evidence["metadata_before_stop"] = before
        # Windows physical threshold and Docker MemAvailable checked before stopping.
        if os.name == "nt":
            free = float(command(["powershell", "-NoProfile", "-Command",
                                  "(Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB"]).strip())
            self.assertGreaterEqual(free, 2.6875, "Do not stop HDFS; separate validation needs permission")
        memory = execute("cat", "/proc/meminfo")
        available = int(re.search(r"MemAvailable:\s+(\d+)", memory).group(1))
        self.assertGreaterEqual(available, (1728 + 1024) * 1024)
        command([*COMPOSE, "stop", "--timeout", "60", "kafka"], timeout=75)
        stopped = self.inspection()["State"]
        self.assertFalse(stopped["OOMKilled"])
        self.assertIn(stopped["ExitCode"], (0, 143), stopped)
        logs = command(["docker", "logs", CONTAINER])
        self.assertIn("[BrokerServer id=1] shut down completed", logs)
        self.assertIn("[QuorumController id=1] closed event queue.", logs)
        self.evidence["graceful_stop"] = stopped
        command([*COMPOSE, "start", "kafka"])
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            state = self.inspection()["State"]
            if state.get("Health", {}).get("Status") == "healthy":
                break
            self.assertTrue(state["Running"], state)
            time.sleep(2)
        else:
            self.fail("Broker not healthy after restart")
        self.assertEqual(execute(*metadata_command), before)
        persisted = []
        for partition, start in self.evidence["start_offsets"].items():
            count = self.evidence["end_offsets"][partition] - start
            if count:
                output = tool("kafka-console-consumer", "--topic", TOPIC, "--partition", str(partition),
                              "--offset", str(start), "--max-messages", str(count), "--timeout-ms", "20000")
                persisted.extend(output.splitlines())
        self.assertCountEqual(persisted, self.evidence["messages"])
        self.assertIn((ROOT / "infrastructure/kafka/cluster.id").read_text().strip(),
                      tool("kafka-metadata-quorum", "describe", "--status"))
        self.evidence["metadata_sha256_before_after"] = before
        self.evidence["persistence"] = "PASS: exact records, offsets and metadata retained"

    def test_08_compressed_oversize_record_is_rejected(self):
        before = tool("kafka-get-offsets", "--topic", TOPIC, "--time", "-1")
        arguments = ["docker", "exec", "-i", *CLI_ENV, CONTAINER,
                     "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", "kafka:9092",
                     "--topic", TOPIC, "--sync", "--compression-codec", "gzip",
                     "--command-property", "max.request.size=131072"]
        result = subprocess.run(arguments, input="A" * 70000 + "\n", text=True,
                                capture_output=True, timeout=40, cwd=ROOT)
        self.assertIn("InvalidRecordException", result.stderr)
        self.assertEqual(tool("kafka-get-offsets", "--topic", TOPIC, "--time", "-1"), before)
        self.assertEqual(self.inspection()["State"]["Health"]["Status"], "healthy")
        self.evidence["compressed_oversize"] = "PASS: 70000-byte record rejected, offsets unchanged"


if __name__ == "__main__":
    unittest.main()
