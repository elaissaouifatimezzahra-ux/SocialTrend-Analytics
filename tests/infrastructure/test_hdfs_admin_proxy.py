"""Opt-in integration checks against the existing local HDFS admin proxy.

Run with SOCIALTREND_HDFS_ADMIN_TESTS=1 after the hdfs/admin profiles are healthy.
No containers, files or HDFS data are created by these tests.
"""

import http.client
import json
import os
import subprocess
import unittest


STATE_PATH = "/jmx?get=Hadoop:service=NameNode,name=NameNodeStatus::State"


@unittest.skipUnless(
    os.environ.get("SOCIALTREND_HDFS_ADMIN_TESTS") == "1",
    "requires the running local hdfs/admin profiles",
)
class HdfsAdminProxyIntegrationTests(unittest.TestCase):
    def request(self, method, path):
        connection = http.client.HTTPConnection("localhost", 19870, timeout=10)
        try:
            connection.request(method, path)
            response = connection.getresponse()
            return response.status, response.read()
        finally:
            connection.close()

    def test_admin_page_reachable(self):
        status, body = self.request("GET", "/dfshealth.html")
        self.assertEqual(status, 200)
        self.assertIn(b"Hadoop", body)

    def test_head_has_no_response_body(self):
        status, body = self.request("HEAD", "/dfshealth.html")
        self.assertEqual(status, 200)
        self.assertEqual(body, b"")

    def test_metrics_reach_the_active_name_node(self):
        status, body = self.request("GET", STATE_PATH)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["beans"][0]["State"], "active")

    def test_mutating_requests_are_rejected(self):
        status, _ = self.request("POST", "/")
        self.assertEqual(status, 403)

    def test_privileged_get_endpoint_is_rejected(self):
        status, _ = self.request("GET", "/logLevel")
        self.assertEqual(status, 403)

    def test_connect_tunnel_is_rejected(self):
        status, _ = self.request("CONNECT", "not-an-upstream.invalid:443")
        self.assertIn(status, (400, 403, 405))

    def test_absolute_uri_cannot_select_another_upstream(self):
        status, body = self.request(
            "GET", "http://not-an-upstream.invalid" + STATE_PATH
        )
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["beans"][0]["State"], "active")

    def test_hdfs_init_has_the_unprivileged_daemon_identity(self):
        for name in ("socialtrend-a-namenode-1", "socialtrend-a-datanode-1-1"):
            status = subprocess.check_output(
                [
                    "docker", "exec", "--user", "1000:100", name,
                    "cat", "/proc/1/status",
                ],
                text=True,
            )
            fields = dict(line.split(":", 1) for line in status.splitlines())
            self.assertEqual(fields["Name"].strip(), "dumb-init")
            self.assertEqual(fields["Uid"].split(), ["1000"] * 4)
            self.assertEqual(fields["Gid"].split(), ["100"] * 4)
            self.assertEqual(int(fields["CapEff"].strip(), 16), 0)
            self.assertEqual(fields["NoNewPrivs"].strip(), "1")

    def test_only_proxy_publishes_a_loopback_port(self):
        names = [
            "socialtrend-a-namenode-1",
            "socialtrend-a-datanode-1-1",
            "socialtrend-a-hdfs-proxy-1",
        ]
        containers = json.loads(
            subprocess.check_output(["docker", "inspect", *names], text=True)
        )
        for container in containers[:2]:
            self.assertFalse(container["HostConfig"]["PortBindings"])
            self.assertEqual(
                set(container["NetworkSettings"]["Networks"]),
                {"socialtrend-a_backend"},
            )
        proxy = containers[2]
        self.assertEqual(
            proxy["HostConfig"]["PortBindings"],
            {"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "19870"}]},
        )
        self.assertEqual(
            set(proxy["NetworkSettings"]["Networks"]),
            {"socialtrend-a_backend", "socialtrend-a_edge"},
        )
        self.assertTrue(proxy["HostConfig"]["ReadonlyRootfs"])
        self.assertEqual(proxy["Config"]["User"], "101:101")


if __name__ == "__main__":
    unittest.main()
