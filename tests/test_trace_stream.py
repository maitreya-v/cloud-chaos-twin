import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from ingestion.contract import TOPICS
from observability.export_sample import sample
from processing.trace_stream import CommittedTraces, TraceSink


class Message(SimpleNamespace):
    def asDict(self):
        return vars(self)


@unittest.skipUnless(importlib.util.find_spec("pyarrow"), "physical Parquet tests use the pipeline environment")
class TraceStreamTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.name = "fixture-checkout"
        payload = sample()["traces"]
        self.row = Message(value=json.dumps(payload), offset=0, partition=0, topic=TOPICS["traces"],
                           timestampType=1, broker_ms=1700000000000)
        self.sink = TraceSink(self.root, self.name)

    def test_checkpoint_retry_and_duplicate_offsets_do_not_republish_spans(self):
        self.sink.commit([self.row], 2)
        original = (self.root/"batch-000002"/"commit.json").read_bytes()
        resumed = TraceSink(self.root, self.name)
        resumed.commit([self.row], 2)
        self.assertEqual(original, (self.root/"batch-000002"/"commit.json").read_bytes())
        self.row.offset = 1
        with self.assertRaisesRegex(ValueError, "Retry input differs"):
            resumed.commit([self.row], 2)
        resumed.commit([self.row], 3)
        self.assertEqual(json.loads((self.root/"batch-000003"/"commit.json").read_text())["spans"], 0)

    def test_reader_rejects_mutation_and_retains_first_observation_time(self):
        self.sink.commit([self.row], 0)
        reader = CommittedTraces(self.root, self.name)
        reader.refresh()
        first = reader.observed.copy()
        reader.refresh()
        self.assertEqual(first, reader.observed)
        path = self.root/"batch-000000"/"spans.parquet"
        with path.open("ab") as output:
            output.write(b"modified")
        with self.assertRaisesRegex(ValueError, "digest verification"):
            CommittedTraces(self.root, self.name).refresh()

    def test_rejects_broker_create_time(self):
        self.row.timestampType = 0
        with self.assertRaisesRegex(ValueError, "append-time"):
            self.sink.commit([self.row], 1)
