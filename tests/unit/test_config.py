import tempfile
import unittest
from pathlib import Path

from adaptive_recommender.common.config import ConfigError, Settings, load_dotenv
from adaptive_recommender.common.spark import (
    CASSANDRA_CONNECTOR,
    ICEBERG_RUNTIME,
    kafka_package,
    spark_conf,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


class SettingsDefaultsTests(unittest.TestCase):
    def test_defaults_target_compose_network(self) -> None:
        s = Settings.from_env({})
        self.assertEqual(s.data_mode, "fixture")
        self.assertEqual(s.kafka_bootstrap_servers, "kafka:29092")
        self.assertEqual(s.kafka_bootstrap_list, ["kafka:29092"])
        self.assertEqual(
            (s.kafka_topic_replay, s.kafka_topic_live, s.kafka_topic_dlq),
            ("ecommerce.replay", "ecommerce.live", "ecommerce.dlq"),
        )
        self.assertEqual(s.stream_input_topics, "ecommerce.replay,ecommerce.live")
        self.assertEqual((s.cassandra_host, s.cassandra_port, s.cassandra_keyspace), ("cassandra", 9042, "ecommerce"))
        self.assertEqual(s.lake_warehouse, "hdfs://namenode:8020/warehouse")
        self.assertEqual(s.checkpoint_root, "hdfs://namenode:8020/checkpoints")
        self.assertEqual(s.spark_shuffle_partitions, 32)
        self.assertEqual(s.stream_watermark, "10 minutes")
        self.assertEqual(s.stream_window, "30 minutes")
        self.assertEqual(s.ranking_config_path, "config/ranking.json")
        self.assertFalse(s.api_produce_to_kafka)

    def test_settings_are_frozen(self) -> None:
        s = Settings.from_env({})
        with self.assertRaises(Exception):
            s.cassandra_host = "x"  # type: ignore[misc]

    def test_checkpoint_path_joins_uri(self) -> None:
        s = Settings.from_env({"CHECKPOINT_ROOT": "hdfs://namenode:8020/checkpoints/"})
        self.assertEqual(s.checkpoint_path("session_intent"), "hdfs://namenode:8020/checkpoints/session_intent")

    def test_env_example_lists_every_setting(self) -> None:
        text = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
        for name in Settings.from_env({}).as_dict():
            self.assertIn(f"{name.upper()}=", text, name)
        self.assertIn("OCI_REGION=", text)


class SettingsOverrideTests(unittest.TestCase):
    def test_env_overrides_and_types(self) -> None:
        s = Settings.from_env(
            {
                "KAFKA_BOOTSTRAP_SERVERS": "localhost:9092, other:9093",
                "CASSANDRA_HOST": "localhost",
                "CASSANDRA_PORT": "19042",
                "SPARK_SHUFFLE_PARTITIONS": "8",
                "DATA_MODE": "sample",
                "SAMPLE_NAME": "S1",
                "STREAM_WATERMARK": "5 minutes",
                "UNRELATED": "ignored",
            }
        )
        self.assertEqual(s.kafka_bootstrap_list, ["localhost:9092", "other:9093"])
        self.assertEqual(s.cassandra_host, "localhost")
        self.assertEqual(s.cassandra_port, 19042)
        self.assertIsInstance(s.cassandra_port, int)
        self.assertEqual(s.spark_shuffle_partitions, 8)
        self.assertEqual((s.data_mode, s.sample_name), ("sample", "S1"))
        self.assertEqual(s.stream_watermark, "5 minutes")
        # Explicit bootstrap keeps the pre-Plan-2 API behaviour: produce to Kafka.
        self.assertTrue(s.api_produce_to_kafka)

    def test_blank_values_fall_back_to_defaults(self) -> None:
        s = Settings.from_env({"CASSANDRA_HOST": "  ", "CASSANDRA_PORT": ""})
        self.assertEqual((s.cassandra_host, s.cassandra_port), ("cassandra", 9042))

    def test_api_produce_flag_explicit(self) -> None:
        self.assertFalse(
            Settings.from_env({"KAFKA_BOOTSTRAP_SERVERS": "k:1", "API_PRODUCE_TO_KAFKA": "false"}).api_produce_to_kafka
        )
        self.assertTrue(Settings.from_env({"API_PRODUCE_TO_KAFKA": "yes"}).api_produce_to_kafka)

    def test_invalid_values_raise(self) -> None:
        bad = [
            {"CASSANDRA_PORT": "abc"},
            {"CASSANDRA_PORT": "0"},
            {"DATA_MODE": "prod"},
            {"SAMPLE_NAME": "S5"},
            {"API_PRODUCE_TO_KAFKA": "maybe"},
            {"KAFKA_TOPIC_LIVE": "ecommerce.replay"},
            {"KAFKA_BOOTSTRAP_SERVERS": " , "},
        ]
        for env in bad:
            with self.subTest(env=env), self.assertRaises(ConfigError):
                Settings.from_env(env)


class DotenvTests(unittest.TestCase):
    def test_load_dotenv_does_not_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / ".env"
            path.write_text(
                "# comment\n\nexport CASSANDRA_HOST=localhost\nCASSANDRA_PORT='19042'\n"
                'STREAM_WATERMARK="5 minutes"\nKAFKA_BOOTSTRAP_SERVERS=localhost:9092 # host\nOCI_REGION=\n',
                encoding="utf-8",
            )
            env = {"CASSANDRA_PORT": "9999"}
            loaded = load_dotenv(path, env)
        self.assertEqual(env["CASSANDRA_HOST"], "localhost")
        self.assertEqual(env["CASSANDRA_PORT"], "9999")  # existing value wins
        self.assertEqual(env["STREAM_WATERMARK"], "5 minutes")
        self.assertEqual(env["KAFKA_BOOTSTRAP_SERVERS"], "localhost:9092")
        self.assertNotIn("CASSANDRA_PORT", loaded)
        s = Settings.from_env(env)
        self.assertEqual((s.cassandra_host, s.cassandra_port), ("localhost", 9999))

    def test_missing_file_is_noop(self) -> None:
        env: dict[str, str] = {}
        self.assertEqual(load_dotenv("does-not-exist.env", env), {})
        self.assertEqual(env, {})


class SparkConfTests(unittest.TestCase):
    def test_base_conf_without_packages(self) -> None:
        conf = spark_conf(Settings.from_env({"SPARK_MASTER": "local[2]"}))
        self.assertEqual(conf["spark.master"], "local[2]")
        self.assertEqual(conf["spark.sql.session.timeZone"], "UTC")
        self.assertEqual(conf["spark.sql.shuffle.partitions"], "32")
        self.assertEqual(conf["spark.hadoop.dfs.replication"], "1")
        self.assertNotIn("spark.jars.packages", conf)

    def test_kafka_package_matches_pyspark_version(self) -> None:
        conf = spark_conf(Settings.from_env({}), packages=("kafka",), pyspark_version="3.5.8")
        self.assertEqual(conf["spark.jars.packages"], kafka_package("3.5.8"))
        self.assertTrue(conf["spark.jars.packages"].endswith(":3.5.8"))

    def test_iceberg_and_cassandra(self) -> None:
        s = Settings.from_env({"LAKE_WAREHOUSE": "file:///tmp/wh", "CASSANDRA_HOST": "localhost"})
        conf = spark_conf(s, packages=("iceberg", "cassandra"))
        self.assertEqual(conf["spark.jars.packages"], f"{ICEBERG_RUNTIME},{CASSANDRA_CONNECTOR}")
        self.assertEqual(conf["spark.sql.catalog.lake"], "org.apache.iceberg.spark.SparkCatalog")
        self.assertEqual(conf["spark.sql.catalog.lake.type"], "hadoop")
        self.assertEqual(conf["spark.sql.catalog.lake.warehouse"], "file:///tmp/wh")
        self.assertIn("IcebergSparkSessionExtensions", conf["spark.sql.extensions"])
        self.assertEqual(conf["spark.cassandra.connection.host"], "localhost")

    def test_unknown_package_rejected(self) -> None:
        with self.assertRaises(ValueError):
            spark_conf(Settings.from_env({}), packages=("flink",))


if __name__ == "__main__":
    unittest.main()
