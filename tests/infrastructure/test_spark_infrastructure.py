"""Opt-in checks against the bounded Spark demonstration, without installing PySpark."""

import http.client
import html
import json
import os
from pathlib import Path
import subprocess
import re
import unittest


ROOT = Path(__file__).resolve().parents[2]


def read_job_proof(name):
    logs = subprocess.check_output(["docker", "logs", name], text=True, stderr=subprocess.DEVNULL)
    lines = [line.removeprefix("SOCIALTREND_RESULT ") for line in logs.splitlines()
             if line.startswith("SOCIALTREND_RESULT ")]
    if len(lines) != 1:
        raise AssertionError(f"Expected one completed proof in {name}, got {len(lines)}")
    return json.loads(lines[0])


class SparkDeploymentStaticTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.compose = json.loads(subprocess.check_output(
            ["docker", "compose", "-f", str(ROOT / "infrastructure/compose.yaml"),
             "--profile", "spark", "--profile", "spark-admin", "config", "--format", "json"], text=True))

    def test_local_job_is_private_and_bounded(self):
        service = self.compose["services"]["spark-local"]
        self.assertFalse(service.get("ports"))
        self.assertEqual(set(service["networks"]), {"backend"})
        self.assertEqual(service["user"], "1000:100")
        self.assertTrue(service["read_only"])
        self.assertEqual(int(service["mem_limit"]), 1792 * 1024**2)
        self.assertEqual(float(service["cpus"]), 2)
        self.assertIn("@sha256:", service["image"])
        temporary = next(mount for mount in service["tmpfs"] if mount.startswith("/tmp:"))
        options = set(temporary.split(":", 1)[1].split(","))
        self.assertTrue({"exec", "nosuid", "nodev", "mode=0700", "size=64m"} <= options)
        self.assertNotIn("noexec", options)
        self.assertFalse(any("master" in name or "worker" in name for name in self.compose["services"]))

    def test_existing_hdfs_proxy_keeps_its_only_port(self):
        rendered = json.loads(subprocess.check_output(
            ["docker", "compose", "-f", str(ROOT / "infrastructure/compose.yaml"),
             "--profile", "hdfs", "--profile", "admin", "config", "--format", "json"], text=True))
        ports = rendered["services"]["hdfs-proxy"]["ports"]
        self.assertEqual(len(ports), 1)
        self.assertEqual(ports[0]["host_ip"], "127.0.0.1")
        self.assertEqual(str(ports[0]["published"]), "19870")

    def test_connector_lock_is_strong_and_complete(self):
        lock = json.loads((ROOT / "infrastructure/spark/dependencies.lock.json").read_text())
        self.assertEqual(len(lock), 5)
        self.assertEqual(len({item["name"] for item in lock}), 5)
        for item in lock:
            self.assertRegex(item["sha512"], r"^[0-9a-f]{128}$")
            self.assertTrue(item["url"].startswith("https://repo.maven.apache.org/maven2/"))


@unittest.skipUnless(os.environ.get("SOCIALTREND_SPARK_UI_TESTS") == "1", "Running demo opt-in required")
class SparkUIIntegrationTests(unittest.TestCase):
    def request(self, method, path):
        connection = http.client.HTTPConnection("127.0.0.1", 14040, timeout=10)
        try:
            connection.request(method, path)
            result = connection.getresponse()
            return result.status, result.read()
        finally:
            connection.close()

    def test_ui_pages_and_executed_tasks(self):
        status, body = self.request("GET", "/api/v1/applications")
        self.assertEqual(status, 200)
        app = json.loads(body)[0]
        self.assertEqual(app["attempts"][0]["appSparkVersion"], "3.5.10")
        assets = set()
        for page in ("/jobs/", "/stages/", "/executors/", "/SQL/"):
            with self.subTest(page=page):
                status, body = self.request("GET", page)
                self.assertEqual(status, 200)
                self.assertIn(b"<html", body.lower())
                self.assertIn(b"SocialTrend technical", body)
                assets.update(html.unescape(asset) for asset in re.findall(
                    r'(?:src|href)="(/static/[^"\s]+\.(?:js|css)(?:\?[^"\s]*)?)"', body.decode()))
        self.assertTrue(any(".css" in asset for asset in assets), assets)
        self.assertTrue(any(".js" in asset for asset in assets), assets)
        for asset in sorted(assets):
            with self.subTest(asset=asset):
                status, body = self.request("GET", asset)
                self.assertEqual(status, 200)
                self.assertTrue(body)
        base = "/api/v1/applications/" + app["id"]
        payloads = {}
        for suffix in ("/jobs", "/stages", "/executors"):
            status, body = self.request("GET", base + suffix)
            self.assertEqual(status, 200)
            payloads[suffix] = json.loads(body)
            self.assertTrue(payloads[suffix])
        self.assertTrue(any("alpha=7" in (job.get("description") or "") for job in payloads["/jobs"]))
        self.assertTrue(any(stage["numCompleteTasks"] > 0 for stage in payloads["/stages"]))
        stage = payloads["/stages"][0]
        status, body = self.request("GET", base + f'/stages/{stage["stageId"]}/{stage["attemptId"]}/taskList')
        self.assertEqual(status, 200)
        self.assertTrue(json.loads(body))
        status, body = self.request("GET", f'/stages/stage/?id={stage["stageId"]}&attempt={stage["attemptId"]}')
        self.assertEqual(status, 200)
        self.assertIn(b"Tasks", body)

    def test_ui_is_read_only(self):
        for method, path in (("GET", "/jobs/job/kill/?id=0"), ("HEAD", "/stages/stage/kill/?id=0"),
                             ("POST", "/jobs/"), ("PUT", "/"), ("DELETE", "/"),
                             ("GET", "/shutdown")):
            with self.subTest(method=method, path=path):
                self.assertEqual(self.request(method, path)[0], 403)

    def test_ui_ports_and_network_isolation(self):
        state = json.loads(subprocess.check_output(["docker", "inspect", "socialtrend-a-spark-ui-proxy-1"], text=True))[0]
        self.assertEqual(state["HostConfig"]["PortBindings"],
                         {"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "14040"}]})
        self.assertEqual(state["Config"]["User"], "101:101")
        self.assertTrue(state["HostConfig"]["ReadonlyRootfs"])
        self.assertFalse(state["HostConfig"]["Privileged"])
        self.assertEqual(state["HostConfig"]["Memory"], 64 * 1024**2)
        self.assertEqual(set(state["NetworkSettings"]["Networks"]), {"socialtrend-a_backend", "socialtrend-a_edge"})


@unittest.skipUnless(os.environ.get("SOCIALTREND_SPARK_PROOF_CONTAINER"), "Completed technical job required")
class SparkJobProofTests(unittest.TestCase):
    def test_real_job_proof(self):
        name = os.environ["SOCIALTREND_SPARK_PROOF_CONTAINER"]
        # Logs are available after exit, without starting a helper or rewriting data.
        proof = read_job_proof(name)
        self.assertEqual(proof["status"], "PASS")
        self.assertEqual(proof["versions"]["spark"], "3.5.10")
        self.assertEqual(proof["versions"]["python_driver"], "3.11.18")
        self.assertTrue(all(w["version"] == "3.11.18" for w in proof["versions"]["python_workers"]))
        self.assertEqual(proof["dataframe"]["totals"], {"alpha": 7, "beta": 3})
        state = json.loads(subprocess.check_output(["docker", "inspect", name], text=True))[0]
        self.assertEqual(state["State"]["ExitCode"], 0)
        self.assertFalse(state["State"]["OOMKilled"])
        self.assertFalse(state["HostConfig"].get("PortBindings"))
        if "hdfs" in proof:
            self.assertEqual(proof["hdfs"]["rows"], 3)
            self.assertFalse(proof["hdfs"]["native_hadoop_loaded"])
            expected_fields = [(field["name"], field["type"]) for field in proof["dataframe"]["schema"]["fields"]]
            self.assertEqual([(field["name"], field["type"]) for field in proof["hdfs"]["schema"]["fields"]],
                             expected_fields)
            self.assertEqual(proof["hdfs"]["permissions"]["/socialtrend/checkpoints"], "700")
            self.assertEqual(proof["hdfs"]["permissions"]["/socialtrend/bronze/posts"], "750")
        if "kafka" in proof:
            self.assertTrue(proof["kafka"]["query_stopped"])
            self.assertEqual(proof["kafka"]["ids"], [0, 1, 2] if proof["mode"] == "kafka-initial" else [0, 1, 2, 3])


@unittest.skipUnless(os.environ.get("SOCIALTREND_SPARK_RESUME_RUN_ID"), "Completed initial and resume jobs required")
class SparkStreamingResumeTests(unittest.TestCase):
    def test_checkpoint_identity_offsets_and_exactly_one_new_record(self):
        run_id = os.environ["SOCIALTREND_SPARK_RESUME_RUN_ID"]
        self.assertRegex(run_id, r"^[a-zA-Z0-9-]{1,40}$")
        initial = read_job_proof(f"socialtrend-a-spark-{run_id}-kafka-initial")["kafka"]
        resumed = read_job_proof(f"socialtrend-a-spark-{run_id}-kafka-resume")["kafka"]
        self.assertEqual(initial["checkpoint"], resumed["checkpoint"])
        self.assertEqual(initial["output"], resumed["output"])
        self.assertEqual(initial["ids"], [0, 1, 2])
        self.assertEqual(resumed["ids"], [0, 1, 2, 3])
        self.assertTrue(initial["query_stopped"] and resumed["query_stopped"])
        first, second = initial["progress"], resumed["progress"]
        self.assertTrue(first and second)
        self.assertEqual(sum(batch["numInputRows"] for batch in first), 3)
        self.assertEqual(sum(batch["numInputRows"] for batch in second), 1)
        self.assertEqual(first[-1]["id"], second[-1]["id"])
        self.assertNotEqual(first[-1]["runId"], second[-1]["runId"])
        self.assertGreater(second[0]["batchId"], first[-1]["batchId"])
        self.assertEqual(first[-1]["sources"][0]["endOffset"], second[0]["sources"][0]["startOffset"])


if __name__ == "__main__":
    unittest.main()
