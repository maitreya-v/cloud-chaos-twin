"""Temporary Collector trace branch and loopback-only Spark/Kafka reader for the project."""
import copy
import ipaddress
import json
import socket
import subprocess
import sys
import time

from ingestion.kafka_io import initialize, snapshot
from observability.paired import ROOT, get, save
from processing.trace_stream import atomic_json, file_hash
from scripts.live_pipeline_check import collector_ready, command, replace


class TraceSession:
    def __init__(self, directory, capture):
        self.directory = directory
        self.capture = capture
        self.output = directory / "stream"
        self.output.mkdir()
        self.bootstrap = "127.0.0.1:19094"
        self.broker = None
        self.process = None
        self.log = None
        self.changes = []
        self.offsets = None

    def start_broker(self):
        # Reuse the pinned image, quorum, retention and resource limits of the replay broker.
        config = json.loads(command(["docker", "compose", "-f", str(ROOT / "ingestion/compose.pilot.yaml"),
                                     "config", "--format", "json"]))["services"]["kafka"]
        network = json.loads(command(["docker", "network", "inspect", "kind"]))[0]
        subnet = next(ipaddress.ip_network(n["Subnet"]) for n in network["IPAM"]["Config"] if ":" not in n["Subnet"])
        used = {v["IPv4Address"].split("/")[0] for v in network.get("Containers", {}).values()}
        address = next(str(subnet.network_address+i) for i in range(245, 200, -1) if str(subnet.network_address+i) not in used)
        name = self.capture + "-broker"
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 19094))
        env = dict(config["environment"], KAFKA_LISTENERS="INTERNAL://:9092,HOST://:9093,CONTROLLER://:9094",
                   KAFKA_ADVERTISED_LISTENERS=f"INTERNAL://{address}:9092,HOST://{self.bootstrap}",
                   KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="INTERNAL:PLAINTEXT,HOST:PLAINTEXT,CONTROLLER:PLAINTEXT",
                   KAFKA_INTER_BROKER_LISTENER_NAME="INTERNAL", KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:9094")
        args = ["docker", "run", "-d", "--name", name, "--label", "cct.capture="+self.capture,
                "--network", "kind", "--ip", address, "--memory", "1g", "--cpus", "1", "--pids-limit", "256",
                "-p", "127.0.0.1:19094:9093"]
        for key, value in env.items():
            args.extend(["-e", f"{key}={value}"])
        self.broker = command(args + [config["image"]]).strip()
        atomic_json(self.directory / "broker.private.json", {"id": self.broker, "name": name, "image": config["image"]})
        for _ in range(40):
            try:
                initialize(self.bootstrap)
                break
            except Exception:
                time.sleep(1)
        else:
            raise RuntimeError("The private broker did not become ready")
        if snapshot(self.bootstrap)["message_count"] != 0:
            raise ValueError("Fresh broker unexpectedly contains messages")
        return address

    def start(self):
        address = self.start_broker()
        query = ["-n", "cct-observability", "get"]
        cm = get(query + ["configmap", "cct-collector", "-o", "json"])["data"]
        template = get(query + ["deployment", "cct-collector", "-o", "json"])["spec"]["template"]
        cfg = json.loads(cm["config.yaml"])
        cfg["processors"]["batch"]["timeout"] = "200ms"
        cfg["exporters"]["kafka/certified"] = {"brokers": [address+":9092"], "producer": {"required_acks": -1},
                                              "traces": {"topic": "cct.traces", "encoding": "otlp_json"}}
        cfg["service"]["pipelines"]["traces"]["exporters"].append("kafka/certified")
        path = self.directory / "collector-study.json"
        save(path, cfg)
        command(["docker", "run", "--rm", "-v", str(path)+":/conf/study.json:ro",
                 template["spec"]["containers"][0]["image"], "validate", "--config=/conf/study.json"], 60)
        new_cm = dict(cm, **{"config.yaml": path.read_text()})
        new_template = copy.deepcopy(template)
        new_template["metadata"]["annotations"]["cct.config-sha256"] = file_hash(path)
        changes = [("configmap", "/data", cm, new_cm), ("deployment", "/spec/template", template, new_template)]
        save(self.directory / "collector-state.private.json", changes)
        for kind, field, original, expected in changes:
            self.changes.append((kind, field, original, expected))
            replace(kind, "cct-collector", field, original, expected)
        collector_ready()
        self.log = (self.directory / "spark.log").open("w")
        self.process = subprocess.Popen([sys.executable, "-u", "-m", "processing.trace_stream",
                                        "--bootstrap", self.bootstrap, "--capture", self.capture,
                                        "--output", str(self.output)], stdout=self.log, stderr=self.log, cwd=ROOT)
        for _ in range(100):
            if self.process.poll() is not None:
                raise RuntimeError("Spark stopped during startup")
            if (self.output / "READY").exists():
                return
            time.sleep(1)
        raise RuntimeError("Spark startup deadline")

    def restore(self):
        errors = []
        for kind, field, original, expected in self.changes:
            try:
                obj = get(["-n", "cct-observability", "get", kind, "cct-collector", "-o", "json"])
                current = obj["data"] if kind == "configmap" else obj["spec"]["template"]
                if current != original:
                    replace(kind, "cct-collector", field, expected, original)
            except Exception as error:
                errors.append(f"{kind} restoration: {error}")
        try:
            if self.changes:
                collector_ready()
            if self.process:
                self.offsets = snapshot(self.bootstrap)
                save(self.directory / "offsets.after.json", self.offsets)
        except Exception as error:
            errors.append(str(error))
        if self.process:
            (self.output / "STOP").touch()
            try:
                if self.process.wait(timeout=100) != 0:
                    errors.append("Spark did not finish cleanly")
            except subprocess.TimeoutExpired:
                self.process.terminate()
                self.process.wait(timeout=30)
                errors.append("Spark drain deadline")
        if self.log:
            self.log.close()
        if self.broker:
            try:
                command(["docker", "stop", "-t", "15", self.broker], 40)
                (self.directory / "broker.log").write_text(command(["docker", "logs", self.broker], 20))
                command(["docker", "rm", "-v", self.broker])
            except Exception as error:
                errors.append(f"Study broker cleanup: {error}")
        return errors
