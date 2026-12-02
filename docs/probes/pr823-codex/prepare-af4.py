"""Prepare a disposable pinned AF4 tree with comparison tests. No production changes."""

import io
from pathlib import Path
import subprocess
import sys
import tarfile

baseline = Path(sys.argv[1]).expanduser().resolve()
destination = Path(sys.argv[2]).expanduser().resolve()
revision = "6ebe4cc68c532afe2f79d7395a1d1ebfdd9571dc"
if destination.exists():
    raise SystemExit("Destination must not exist: " + str(destination))
destination.mkdir(parents=True)
archive = subprocess.check_output(["git", "-C", str(baseline), "archive", revision])
with tarfile.open(fileobj=io.BytesIO(archive)) as source:
    source.extractall(destination, filter="data")

pom = destination / "pom.xml"
extra = """
        <dependency>
            <groupId>org.assertj</groupId><artifactId>assertj-core</artifactId>
            <version>3.27.7</version><scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework</groupId><artifactId>spring-jdbc</artifactId>
            <version>${spring.version}</version><scope>test</scope>
        </dependency>
"""
pom.write_text(pom.read_text().replace("    <dependencies>", "    <dependencies>" + extra, 1))

for source in (Path(__file__).parent / "af4").glob("*.java"):
    package = next(line for line in source.read_text().splitlines() if line.startswith("package "))
    package = package.removeprefix("package ").removesuffix(";").replace(".", "/")
    if "/springboot/" in package:
        module = "axon-mongo-spring-boot-autoconfigure"
    elif package.endswith("/spring"):
        module = "axon-mongo-spring"
    else:
        module = "mongo"
    target = destination / module / "src/test/java" / package / source.name
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(source.read_text())
print("Prepared", revision, "at", destination)
