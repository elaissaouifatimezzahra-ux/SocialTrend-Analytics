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
    def request_details(self, method, path, headers=None):
        connection = http.client.HTTPConnection("localhost", 19870, timeout=10)
        try:
            connection.request(method, path, headers=headers or {})
            response = connection.getresponse()
            return response.status, response.read(), dict(response.getheaders())
        finally:
            connection.close()

    def request(self, method, path):
        status, body, _ = self.request_details(method, path)
        return status, body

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

    def test_native_explorer_assets_are_available(self):
        status, body = self.request("GET", "/explorer.html")
        self.assertEqual(status, 200)
        self.assertIn(b"explorer.js", body)
        status, body = self.request("GET", "/explorer.js")
        self.assertEqual(status, 200)
        self.assertIn(b"?op=LISTSTATUS", body)

    def test_lake_directory_navigation_preserves_permissions(self):
        # All thirteen existing lake directories; no arbitrary descendant path.
        expected = {
            "/": {"socialtrend": "750"},
            "/socialtrend": {"bronze": "750", "silver": "750", "gold": "750",
                             "checkpoints": "700", "rejected": "700"},
            "/socialtrend/bronze": {"posts": "750"},
            "/socialtrend/silver": {"cleaned_posts": "750", "enriched_posts": "750"},
            "/socialtrend/gold": {"trends": "750", "hashtags": "750",
                                  "sentiments": "750", "topics": "750"},
        }
        leaves = [parent + "/" + child for parent, children in expected.items()
                  if parent != "/" for child in children]
        for path in dict.fromkeys([*expected, *leaves]):
            with self.subTest(path=path):
                status, body = self.request("GET", "/webhdfs/v1" + path + "?op=LISTSTATUS")
                self.assertEqual(status, 200, path)
                entries = json.loads(body)["FileStatuses"]["FileStatus"]
                directories = {entry["pathSuffix"]: entry for entry in entries
                               if entry["type"] == "DIRECTORY"}
                if path in expected:
                    self.assertEqual(set(directories), set(expected[path]))
                    for name, permission in expected[path].items():
                        self.assertEqual(directories[name]["permission"], permission)
                        self.assertEqual(directories[name]["owner"], "hadoop")
                        self.assertEqual(directories[name]["group"], "users")

    def test_listing_head_has_no_body(self):
        status, body = self.request("HEAD", "/webhdfs/v1/socialtrend?op=LISTSTATUS")
        self.assertEqual(status, 200)
        self.assertEqual(body, b"")

    def test_listing_discards_client_identity_headers_and_auth_cookie(self):
        status, body, headers = self.request_details(
            "GET", "/webhdfs/v1/socialtrend/checkpoints?op=LISTSTATUS",
            {"Cookie": "hadoop.auth=invalid-test-cookie", "Authorization": "Negotiate invalid",
             "Remote-User": "not-hadoop", "X-Forwarded-User": "not-hadoop"},
        )
        self.assertEqual(status, 200)
        self.assertIn("FileStatuses", json.loads(body))
        self.assertNotIn("set-cookie", {key.lower() for key in headers})
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertNotIn("Access-Control-Allow-Origin", headers)

    def test_webhdfs_rejects_identity_and_extra_query_parameters(self):
        for suffix in ("&user.name=hadoop", "&user.name=dr.who", "&doas=hadoop",
                       "&delegation=invalid", "&op=DELETE", "&OP=LISTSTATUS",
                       ";user.name=hadoop", "&%75ser.name=hadoop", "&_=1"):
            with self.subTest(suffix=suffix):
                status, _ = self.request("GET", "/webhdfs/v1/socialtrend?op=LISTSTATUS" + suffix)
                self.assertEqual(status, 403)

    def test_webhdfs_denies_other_operations_including_file_content(self):
        # GET cannot execute these write operations even if the proxy regresses.
        # Never send DELETE+DELETE or PUT+SETPERMISSION to an existing HDFS path.
        for operation in ("OPEN", "GETFILESTATUS", "GET_BLOCK_LOCATIONS", "DELETE",
                          "MKDIRS", "SETPERMISSION", "SETOWNER", "RENAME", "CREATE"):
            with self.subTest(operation=operation):
                status, _ = self.request("GET", "/webhdfs/v1/socialtrend?op=" + operation)
                self.assertEqual(status, 403)
        status, _ = self.request(
            "GET", "/webhdfs/v1/socialtrend/checkpoints/technical-hdfs-check-v1.txt?op=OPEN"
        )
        self.assertEqual(status, 403)

    def test_webhdfs_denies_mutating_methods(self):
        # LISTSTATUS is not a valid write operation: a broken filter cannot mutate data.
        for method in ("POST", "PUT", "DELETE", "PATCH", "OPTIONS"):
            with self.subTest(method=method):
                status, _ = self.request(method, "/webhdfs/v1/socialtrend?op=LISTSTATUS")
                self.assertEqual(status, 403)

    def test_webhdfs_denies_out_of_scope_or_noncanonical_requests(self):
        for path in (
            "/webhdfs/v1/other?op=LISTSTATUS",
            "/webhdfs/v1/socialtrend-other?op=LISTSTATUS",
            "/webhdfs/v1/socialtrend/new-unapproved-directory?op=LISTSTATUS",
            "/webhdfs/v1/socialtrend/checkpoints/technical-hdfs-check-v1.txt?op=LISTSTATUS",
            "/webhdfs/v1/socialtrend/../socialtrend?op=LISTSTATUS",
            "/webhdfs/v1/%73ocialtrend?op=LISTSTATUS",
            "/webhdfs/v1/socialtrend%2fcheckpoints?op=LISTSTATUS",
            "/webhdfs/v1/socialtrend%252fcheckpoints?op=LISTSTATUS",
            "/webhdfs/v1/socialtrend;ignored?op=LISTSTATUS",
            "/webhdfs/v1/socialtrend?op=%4cISTSTATUS",
            "/webhdfs/v1/socialtrend?op=liststatus",
            "/webhdfs/v1/socialtrend?user.name=hadoop&op=LISTSTATUS",
        ):
            with self.subTest(path=path):
                status, _ = self.request("GET", path)
                self.assertEqual(status, 403)


if __name__ == "__main__":
    unittest.main()
