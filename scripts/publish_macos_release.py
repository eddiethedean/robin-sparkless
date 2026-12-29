"""Check the local Mac wheels against the tagged hosted release, then optionally upload."""

import argparse
import json
from pathlib import Path
import subprocess
import sys

from check_pypi_storage import check_project_storage, fetch_project_files
from release_inventory import distribution_specs, macos_wheel_names
from verify_candidate_inventory import build_candidate_inventory
from verify_public_release_416 import _fetch_json, _retry


ROOT = Path(__file__).resolve().parents[1]


def pending_files(hosted, local, project, published):
    """Only absent, verified Mac filenames are eligible for a new upload."""
    expected = {item["name"]: item["sha256"] for item in hosted["files"]}
    mac = {item["name"]: item["sha256"] for item in local["files"]}
    if set(mac) != macos_wheel_names(project, local["version"]) or set(expected) & set(
        mac
    ):
        raise ValueError(f"incorrect macOS split for {project}")
    if not expected or not expected.keys() <= published.keys():
        raise ValueError(f"hosted release incomplete for {project}")
    combined = {**expected, **mac}
    for name, digest in published.items():
        if name not in combined or digest != combined[name]:
            raise ValueError(f"unexpected or changed PyPI file: {name}")
    return sorted(mac.keys() - published.keys())


def check_release(dist, hosted, local):
    for key in ("api_version", "engine_version", "source_revision"):
        if hosted[key] != local[key]:
            raise ValueError(f"hosted and local candidates differ in {key}")
    pending = []
    for spec in distribution_specs(
        local["api_version"], local["engine_version"], scope="macos"
    ):
        project = spec.project
        directory = dist / spec.directory
        remote = _fetch_json(f"https://pypi.org/pypi/{project}/{spec.version}/json")
        info = remote["info"]
        if (
            info["version"] != spec.version
            or info["name"].lower().replace("_", "-") != project
        ):
            raise ValueError(f"wrong release metadata for {project}")
        published = {
            item["filename"]: item["digests"]["sha256"] for item in remote["urls"]
        }
        names = pending_files(
            hosted["distributions"][project],
            local["distributions"][project],
            project,
            published,
        )
        check_project_storage(directory, fetch_project_files(project))
        pending.extend(directory / name for name in names)
    return pending


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist", type=Path, required=True)
    parser.add_argument("--hosted-manifest", type=Path, required=True)
    parser.add_argument(
        "--publish", action="store_true", help="Upload verified missing files to PyPI"
    )
    args = parser.parse_args()
    dist = args.dist.resolve()
    hosted = json.loads(args.hosted_manifest.read_text())
    local = json.loads((dist / "candidate-inventory.json").read_text())
    tag = "v" + local["api_version"]
    revision = subprocess.check_output(
        ["git", "rev-parse", "--verify", f"refs/tags/{tag}^{{commit}}"],
        cwd=ROOT,
        text=True,
    ).strip()
    if (
        subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip()
        != revision
    ):
        raise ValueError(f"check out {tag} before verifying publication")
    if build_candidate_inventory(ROOT, revision, scope="macos", dist=dist) != local:
        raise ValueError("macOS artifacts changed or were built from another revision")
    pending = check_release(dist, hosted, local)
    if not pending:
        print("All four macOS wheels are already published and verified.")
        return
    print("Pending macOS wheels", *(p.name for p in pending), sep="\n")
    if not args.publish:
        print("Dry run complete. No files uploaded.")
        return
    subprocess.run(
        [
            sys.executable,
            "-m",
            "twine",
            "upload",
            "--non-interactive",
            "--repository-url",
            "https://upload.pypi.org/legacy/",
            *pending,
        ],
        check=True,
    )

    def verify_upload():
        if check_release(dist, hosted, local):
            raise ValueError("waiting for PyPI to list every macOS wheel")

    _retry(verify_upload)
    print("Verified published macOS wheel hashes.")


if __name__ == "__main__":
    main()
