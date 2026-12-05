"""Offline build step: verify pinned inputs and extract only the required runtime."""

import hashlib
import json
from pathlib import Path
import shutil
import tarfile


ARTIFACTS = Path("/artifacts")
SPARK_SHA512 = "45b47b81e28e78ec9604f42615e9dd751f5bfad83cce7e5400d11409bd5425a86748e996496981284312c5f75697606c85c75bca7c7aa09a692b6d4594353e88"
JAVA_SHA256 = "5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009"


def verify(path, algorithm, expected):
    with path.open("rb") as stream:
        actual = hashlib.file_digest(stream, algorithm).hexdigest()
    if actual != expected:
        raise ValueError(f"Checksum mismatch: {path.name}")


def main():
    spark_archive = ARTIFACTS / "spark-3.5.10-bin-hadoop3.tgz"
    java_archive = ARTIFACTS / "OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz"
    verify(spark_archive, "sha512", SPARK_SHA512)
    verify(java_archive, "sha256", JAVA_SHA256)
    Path("/opt").mkdir(exist_ok=True)
    prefix = "spark-3.5.10-bin-hadoop3/"
    with tarfile.open(spark_archive) as archive:
        members = []
        for member in archive.getmembers():
            if not member.name.startswith(prefix):
                continue
            relative = member.name[len(prefix):]
            if relative.split("/")[0] in {"bin", "jars", "python", "RELEASE"}:
                member.name = "spark/" + relative
                members.append(member)
        archive.extractall("/opt", members=members, filter="data")
    with tarfile.open(java_archive) as archive:
        archive.extractall("/opt/java", filter="data")
    java_root, = Path("/opt/java").iterdir()
    java_root.rename("/opt/java/openjdk")
    for dependency in json.loads(Path("/build/dependencies.lock.json").read_text()):
        source = ARTIFACTS / dependency["name"]
        verify(source, "sha512", dependency["sha512"])
        target = Path("/opt/spark/jars") / source.name
        # Keep distribution dependencies intact; reject conflicting versions.
        stem = source.name.rsplit("-", 1)[0]
        others = list(target.parent.glob(stem + "-*.jar"))
        if others and not target.exists():
            raise ValueError(f"Conflicting bundled dependency: {others}")
        if not target.exists():
            shutil.copyfile(source, target)
    if list(Path("/opt/spark/jars").glob("parquet-avro-*.jar")):
        raise ValueError("Unexpected parquet-avro: security qualification required")
    inventory = sorted(path.name for path in Path("/opt/spark/jars").glob("*.jar"))
    Path("/opt/spark/jars-inventory.json").write_text(json.dumps(inventory, indent=2) + "\n")


if __name__ == "__main__":
    main()
