"""P9: the Kubernetes manifests are consistent (text checks only; the real proof is evidence/deploy/kind-smoke-*.txt)."""

import re
import unittest
from pathlib import Path

K8S = Path(__file__).resolve().parents[2] / "deploy" / "k8s"


class ManifestTests(unittest.TestCase):
    def test_kustomization_lists_existing_files(self):
        text = (K8S / "kustomization.yaml").read_text(encoding="utf-8")
        listed = re.findall(r"^\s+- (\S+\.yaml)\s*$", text, flags=re.M)
        self.assertGreaterEqual(len(listed), 7)
        for name in listed:
            self.assertTrue((K8S / name).is_file(), name)

    def test_every_object_is_in_the_namespace_and_no_latest_tags(self):
        for name in ("config", "cassandra", "kafka", "jobs", "api", "web"):
            text = (K8S / f"{name}.yaml").read_text(encoding="utf-8")
            kinds = text.count("\nkind: ") + (1 if text.startswith("kind: ") else 0)
            self.assertEqual(text.count("namespace: adaptive-rec"), kinds, name)
            self.assertNotIn(":latest", text, name)

    def test_smoke_level_resources_and_replicas(self):
        cass = (K8S / "cassandra.yaml").read_text(encoding="utf-8")
        self.assertIn("replicas: 1", cass)
        self.assertIn("MAX_HEAP_SIZE, value: 1024M", cass)
        self.assertIn("replicas: 2", (K8S / "api.yaml").read_text(encoding="utf-8"))

    def test_api_waits_for_the_seed_and_uses_the_fixture_keyspace(self):
        self.assertIn("wait_for_seed.py", (K8S / "api.yaml").read_text(encoding="utf-8"))
        self.assertIn("CASSANDRA_KEYSPACE: ecommerce_fixture", (K8S / "config.yaml").read_text(encoding="utf-8"))  # D-25

    def test_kafka_service_publishes_not_ready_addresses(self):
        self.assertIn("publishNotReadyAddresses: true", (K8S / "kafka.yaml").read_text(encoding="utf-8"))

    def test_seed_export_is_small(self):
        seed = K8S / "seed-data"
        if seed.is_dir():
            self.assertLessEqual(sum(f.stat().st_size for f in seed.rglob("*") if f.is_file()), 5 * 1024 * 1024)


if __name__ == "__main__":
    unittest.main()
