"""Run the same four pipeline processes on a host without Docker."""

import atexit
import hashlib
import os
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from .db import database_path

KAFKA_VERSION = "4.1.2"
DISTRIBUTION = f"kafka_2.13-{KAFKA_VERSION}"
SHA512 = (
    "78ac6e488b1071122f9608dfdb363f6fe50e1dbbc492347002c0398dfbf77e0d"
    "8caa5bf794c5937379721004dfe92025937d238b0faf4eb715529417fd43b491"
)
BOOTSTRAP = "127.0.0.1:9092"


def install_kafka(root):
    installed = root / DISTRIBUTION
    if installed.is_dir():
        return installed

    with tempfile.TemporaryDirectory(dir=root) as temp:
        archive = Path(temp) / "kafka.tgz"
        for mirror in ("https://downloads.apache.org", "https://archive.apache.org/dist"):
            try:
                with urlopen(f"{mirror}/kafka/{KAFKA_VERSION}/{DISTRIBUTION}.tgz", timeout=30) as response:
                    with archive.open("wb") as target:
                        shutil.copyfileobj(response, target)
                break
            except (URLError, TimeoutError) as exc:
                print(f"Kafka download from {mirror} failed: {exc}", flush=True)
        else:
            raise RuntimeError("Could not download the Apache Kafka distribution")

        with archive.open("rb") as package:
            digest = hashlib.file_digest(package, "sha512").hexdigest()
        if digest != SHA512:
            raise RuntimeError("Apache Kafka distribution did not match the pinned SHA-512 digest")
        with tarfile.open(archive) as package:
            package.extractall(temp, filter="data")
        (Path(temp) / DISTRIBUTION).rename(installed)

    return installed


def broker_command(root, env):
    kafka = install_kafka(root)
    broker_data = root / "broker-data"
    properties = root / "broker.properties"
    properties.write_text(f"""process.roles=broker,controller
node.id=1
listeners=PLAINTEXT://{BOOTSTRAP},CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://{BOOTSTRAP}
controller.listener.names=CONTROLLER
controller.quorum.voters=1@127.0.0.1:9093
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs={broker_data}
offsets.topic.replication.factor=1
offsets.topic.num.partitions=8
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
log.retention.hours=24
""", encoding="utf-8")
    if not (broker_data / "meta.properties").exists():
        storage = str(kafka / "bin/kafka-storage.sh")
        cluster_id = subprocess.check_output([storage, "random-uuid"], env=env, text=True).strip()
        subprocess.run([storage, "format", "-t", cluster_id, "-c", str(properties)], env=env, check=True)
    return [str(kafka / "bin/kafka-server-start.sh"), str(properties)]


def launch_demo():
    process = subprocess.Popen([sys.executable, "-u", "-m", "weather.hosted"])

    def stop():
        if process.poll() is None:
            process.terminate()

    atexit.register(stop)
    return process


def supervise():
    def shutdown(_signum, _frame):
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, shutdown)
    root = database_path().resolve().parent / "hosted-kafka"
    root.mkdir(parents=True, exist_ok=True)
    env = os.environ | {
        "KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP,
        "KAFKA_HEAP_OPTS": "-Xms96m -Xmx192m",
        "KAFKA_OPTS": "-XX:ActiveProcessorCount=2",
        "PYTHONUNBUFFERED": "1",
    }
    commands = {"kafka": broker_command(root, env)}
    for module in ("producer", "consumer", "analytics"):
        commands[module] = [sys.executable, "-m", f"weather.{module}"]

    children = {}
    try:
        while True:
            for name, command in commands.items():
                process = children.get(name)
                if process is None or process.poll() is not None:
                    if process is not None:
                        print(f"Restarting {name} after exit status {process.returncode}", flush=True)
                    children[name] = subprocess.Popen(command, env=env)
            time.sleep(3)
    finally:
        # Keep the broker up while the consumers leave their Kafka groups.
        broker = children.pop("kafka", None)
        for process in children.values():
            stop_process(process, signal.SIGINT)
        if broker is not None:
            stop_process(broker, signal.SIGTERM)


def stop_process(process, signum):
    if process.poll() is not None:
        return
    process.send_signal(signum)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


if __name__ == "__main__":
    supervise()
