import re
import unittest
from pathlib import Path

from adaptive_recommender.common.config import Settings
from adaptive_recommender.common.kafka_topics import (
    expected_partitions,
    missing_topics,
    partition_mismatches,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


class KafkaTopicContractTests(unittest.TestCase):
    def test_expected_partitions_follow_d15(self) -> None:
        self.assertEqual(
            expected_partitions(Settings.from_env({})),
            {"ecommerce.replay": 6, "ecommerce.live": 3, "ecommerce.dlq": 1},
        )

    def test_missing_topics(self) -> None:
        self.assertEqual(missing_topics(["a", "b"], ["b", "c", " ", "", "c"]), ["c"])
        self.assertEqual(missing_topics(["a"], ["a"]), [])

    def test_partition_mismatches(self) -> None:
        expected = {"r": 6, "l": 3, "d": 1}
        self.assertEqual(partition_mismatches({"r": 6, "l": 3, "d": 1}, expected), {})
        self.assertEqual(partition_mismatches({"r": 1, "l": 3}, expected), {"r": (1, 6), "d": (None, 1)})

    def test_compose_kafka_init_matches_contract(self) -> None:
        compose = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        specs = dict(re.findall(r"(ecommerce\.\w+):(\d+)", compose))
        self.assertEqual({k: int(v) for k, v in specs.items()}, expected_partitions(Settings.from_env({})))
        self.assertIn('KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"', compose)

    def test_no_topic_auto_creation_in_code(self) -> None:
        for path in [*(REPO_ROOT / "src").rglob("*.py"), *(REPO_ROOT / "scripts").glob("*.py"), REPO_ROOT / "api" / "main.py"]:
            text = path.read_text(encoding="utf-8")
            self.assertNotIn("NewTopic", text, str(path))
            self.assertNotIn("create_topics", text, str(path))


if __name__ == "__main__":
    unittest.main()
