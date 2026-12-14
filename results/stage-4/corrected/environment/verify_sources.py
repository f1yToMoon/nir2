"""Fingerprint the Python source and package metadata inside the running CAPL container."""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import subprocess
import tarfile


def command(*args: str) -> bytes:
    return subprocess.check_output(args)


def wanted(path: str) -> bool:
    return path == "pyproject.toml" or (path.startswith("src/capl/") and path.endswith(".py"))


def tree(ref: str) -> dict[str, str]:
    paths = command("git", "ls-tree", "-r", "--name-only", ref, "--", "src/capl", "pyproject.toml")
    return {p: hashlib.sha256(command("git", "show", f"{ref}:{p}")).hexdigest()
            for p in paths.decode().splitlines() if wanted(p)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference")
    parser.add_argument("--compare")
    parser.add_argument("--container", default="nir-capl-1")
    args = parser.parse_args()
    docker = ("docker", "exec", args.container)
    data = command(*docker, "tar", "-C", "/app", "-cf", "-", "src/capl", "pyproject.toml")
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        actual = {}
        for member in archive:
            if member.isfile() and wanted(member.name):
                source = archive.extractfile(member)
                if source is None:
                    raise ValueError(f"unreadable file {member.name}")
                with source:
                    actual[member.name] = hashlib.sha256(source.read()).hexdigest()

    def differences(expected: dict[str, str]) -> list[str]:
        return sorted(p for p in actual.keys() | expected.keys() if actual.get(p) != expected.get(p))

    if mismatch := differences(tree(args.reference)):
        raise ValueError(f"container source differs from {args.reference}: {mismatch}")
    image = command("docker", "inspect", "--format", "{{.Image}}", args.container).decode().strip()
    report = {"container": args.container, "image": image,
              "reference": args.reference, "files_sha256": dict(sorted(actual.items()))}
    if args.compare:
        report["differences_from"] = args.compare
        report["differences"] = differences(tree(args.compare))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
