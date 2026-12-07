"""Run the same four pipeline processes on a host without Docker."""

import atexit
import hashlib
import os
import platform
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
JAVA_TAG = "17.0.21.1+2"
JAVA_RELEASE = "https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2"
JAVA_ARCHIVES = {
    "x86_64": ("x64", "5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009"),
    "aarch64": ("aarch64", "ed968eb2cde06ba38c3d957956cab7faced9181aaeebed4904f89e2e6efa8d11"),
}


def install_archive(root, directory, urls, algorithm, checksum):
    installed = root / directory
    if installed.is_dir():
        return installed

    with tempfile.TemporaryDirectory(dir=root) as temp:
        archive = Path(temp) / "download.tar.gz"
        for url in urls:
            try:
                with urlopen(url, timeout=60) as response:
                    with archive.open("wb") as target:
                        shutil.copyfileobj(response, target)
                with archive.open("rb") as package:
                    if hashlib.file_digest(package, algorithm).hexdigest() != checksum:
                        raise ValueError("checksum did not match")
            except (URLError, TimeoutError) as exc:
                print(f"Download failed for {url}: {exc}", flush=True)
            except ValueError as exc:
                print(f"Verification failed for {url}: {exc}", flush=True)
            else:
                break
        else:
            raise RuntimeError(f"Could not download and verify {directory}")

        with tarfile.open(archive) as package:
            package.extractall(temp, filter="data")
        (Path(temp) / directory).rename(installed)

    return installed


def java_environment(root):
    build = JAVA_ARCHIVES.get(platform.machine())
    if sys.platform != "linux" or build is None:
        return {}

    arch, checksum = build
    name = f"OpenJDK17U-jre_{arch}_linux_hotspot_17.0.21.1_2.tar.gz"
    java = install_archive(root, f"jdk-{JAVA_TAG}-jre", [f"{JAVA_RELEASE}/{name}"], "sha256", checksum)
    return {"JAVA_HOME": str(java)}


def broker_command(root, env):
    kafka = install_archive(
        root,
        DISTRIBUTION,
        [
            f"https://downloads.apache.org/kafka/{KAFKA_VERSION}/{DISTRIBUTION}.tgz",
            f"https://archive.apache.org/dist/kafka/{KAFKA_VERSION}/{DISTRIBUTION}.tgz",
        ],
        "sha512",
        SHA512,
    )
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
    env = os.environ | java_environment(root) | {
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
