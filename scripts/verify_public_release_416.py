"""Verify coordinated Sparkless package inventories after publication."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

from release_inventory import macos_wheel_names, platform_key

VERSION = "4.16.0"
PYPI_PLATFORMS = {
    "sparkless-server-bin": {
        "manylinux_2_35_x86_64",
        "macosx_15_0_arm64",
        "macosx_15_0_x86_64",
        "win_amd64",
    },
    "sparkless": {
        "macosx_10_12_x86_64",
        "macosx_11_0_arm64",
        "manylinux_2_17_x86_64.manylinux2014_x86_64",
        "manylinux_2_28_aarch64",
        "musllinux_1_2_aarch64",
        "musllinux_1_2_x86_64",
        "win_amd64",
        "win_arm64",
    },
}
PYPI_PLATFORMS_BY_VERSION = {
    VERSION: PYPI_PLATFORMS,
    "4.16.1": {
        "sparkless-server-bin": {
            "manylinux_2_28_x86_64",
            "macosx_14_0_arm64",
        },
        "sparkless": PYPI_PLATFORMS["sparkless"],
    },
    "4.17.0": {
        "sparkless-server-bin": {
            "manylinux_2_28_x86_64",
            "macosx_14_0_arm64",
        },
        "sparkless": PYPI_PLATFORMS["sparkless"],
    },
    "4.18.0": {
        "sparkless-server-bin": {
            "manylinux_2_28_x86_64",
            "macosx_14_0_arm64",
        },
        "sparkless": PYPI_PLATFORMS["sparkless"],
    },
    "4.19.0": {
        "sparkless-testing": {"any"},
        "sparkless": {"any"},
    },
    "4.20.0": {
        "sparkless-testing": {"any"},
        "sparkless": {"any"},
    },
}
SPLIT_PYPI_PLATFORMS = {
    "sparkless": {"any"},
    "sparkless-native": (
        PYPI_PLATFORMS["sparkless"] - {"manylinux_2_17_x86_64.manylinux2014_x86_64"}
        | {"manylinux2014_x86_64.manylinux_2_17_x86_64"}
    ),
}
CRATES = (
    "spark-sql-parser",
    "robin-sparkless-core",
    "robin-sparkless-polars",
    "robin-sparkless",
    "sparkless-server",
)
PRODUCT_CRATES_419 = (
    "robin-sparkless-duckdb",
    "sparkless-server-core",
    "sparkless-server-runtime",
    "sparkless-server-http",
    "sparkless-server-connect",
    "sparkless-server-polars",
    "sparkless-server-duckdb",
)
PRODUCT_PYPI_PROJECTS_419 = (
    "sparkless-connect",
    "sparkless-server",
    "sparkless-server-duckdb",
)
USER_AGENT = (
    "sparkless-release-verifier (https://github.com/eddiethedean/robin-sparkless)"
)


def _fetch_json(url: str, timeout: float = 15.0) -> dict[str, Any]:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def _fetch_distribution(url: str) -> bytes:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != "files.pythonhosted.org":
        raise ValueError("PyPI returned an unexpected distribution URL")
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=60.0) as response:
        return response.read()


def preserve_existing_pypi_files(
    local_directory: Path,
    project: str,
    version: str = VERSION,
    allow_subset: bool = False,
) -> list[str]:
    """Replace candidate files already on PyPI with the immutable published bytes."""
    url = "https://pypi.org/pypi/{}/{}/json".format(project, version)
    try:
        data = _fetch_json(url)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return []
        raise

    info = data.get("info", {})
    if info.get("version") != version:
        raise ValueError("PyPI returned a different version while preserving files")
    if info.get("name", "").lower().replace("_", "-") != project:
        raise ValueError("PyPI returned a different project while preserving files")

    candidates = {
        path.name: path for path in local_directory.iterdir() if path.is_file()
    }
    preserved = []
    for entry in data.get("urls", []):
        filename = entry.get("filename", "")
        if allow_subset and filename not in candidates:
            continue
        if Path(filename).name != filename or filename not in candidates:
            raise ValueError(
                "published PyPI file is not present in the verified candidate: {}".format(
                    filename
                )
            )
        expected_hash = entry.get("digests", {}).get("sha256", "")
        if not re.fullmatch(r"[0-9a-f]{64}", expected_hash):
            raise ValueError("{} has a malformed SHA-256 digest".format(filename))
        candidate = candidates[filename]
        current_hash = hashlib.sha256(candidate.read_bytes()).hexdigest()
        if current_hash == expected_hash:
            continue

        published_bytes = _fetch_distribution(entry.get("url", ""))
        published_hash = hashlib.sha256(published_bytes).hexdigest()
        if published_hash != expected_hash:
            raise ValueError(
                "downloaded PyPI file does not match its published digest: {}".format(
                    filename
                )
            )
        temporary_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb", dir=local_directory, prefix=".pypi-preserved-", delete=False
            ) as temporary:
                temporary.write(published_bytes)
                temporary_path = Path(temporary.name)
            os.replace(temporary_path, candidate)
        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)
        preserved.append(filename)
    return preserved


def validate_pypi_release(
    data: dict[str, Any],
    project: str,
    version: str = VERSION,
    local_directory: Path | None = None,
    *,
    hosted_only: bool = False,
) -> None:
    if data.get("info", {}).get("version") != version:
        raise ValueError("{} does not report version {}".format(project, version))
    if data.get("info", {}).get("name", "").lower().replace("_", "-") != project:
        raise ValueError(
            "PyPI returned metadata for the wrong project: {}".format(project)
        )

    if version.startswith("4.16.") and version != "4.16.0":
        inventory_version = "4.16.1"
    elif version.startswith("4.17."):
        inventory_version = "4.17.0"
    elif version.startswith("4.18."):
        inventory_version = "4.18.0"
    elif version.startswith("4.19."):
        inventory_version = "4.19.0"
    elif version.startswith("4.20."):
        inventory_version = "4.20.0"
    else:
        inventory_version = version
    try:
        if project == "sparkless-native" or (
            project == "sparkless" and tuple(map(int, version.split("."))) >= (4, 18, 1)
        ):
            expected_platforms = SPLIT_PYPI_PLATFORMS[project]
        else:
            expected_platforms = PYPI_PLATFORMS_BY_VERSION[inventory_version][project]
    except KeyError as error:
        raise ValueError(
            "no PyPI platform inventory is recorded for {} {}".format(project, version)
        ) from error
    if hosted_only and project == "sparkless-native":
        expected_platforms = {
            p for p in expected_platforms if not p.startswith("macosx_")
        }
    wheel_platforms = set()
    sdist_count = 0
    # A tag workflow can be retried after the independent local upload.
    local_macos = macos_wheel_names(project, version) if hosted_only else set()
    files = [
        entry
        for entry in data.get("urls", [])
        if entry.get("filename") not in local_macos
    ]
    for entry in files:
        filename = entry.get("filename", "")
        digest = entry.get("digests", {}).get("sha256", "")
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("{} has a malformed SHA-256 digest".format(filename))
        if filename.endswith(".whl"):
            fields = filename[:-4].split("-")
            if len(fields) != 5:
                raise ValueError("{} is not a valid wheel filename".format(filename))
            wheel_platforms.add(platform_key(fields[-1]))
        elif filename.endswith(".tar.gz"):
            sdist_count += 1
        else:
            raise ValueError("unexpected PyPI distribution: {}".format(filename))

    if wheel_platforms != {platform_key(p) for p in expected_platforms}:
        raise ValueError(
            "{} wheel platforms differ: expected {}, found {}".format(
                project, sorted(expected_platforms), sorted(wheel_platforms)
            )
        )
    expected_sdists = (
        1 if project in {"sparkless", "sparkless-native", "sparkless-testing"} else 0
    )
    if sdist_count != expected_sdists:
        raise ValueError(
            "{} has {} source distributions, expected {}".format(
                project, sdist_count, expected_sdists
            )
        )
    expected_files = len(expected_platforms) + expected_sdists
    if len(files) != expected_files:
        raise ValueError(
            "{} has {} files, expected {}".format(project, len(files), expected_files)
        )

    if local_directory is not None:
        local_hashes = {
            path.name: hashlib.sha256(path.read_bytes()).hexdigest()
            for path in local_directory.iterdir()
            if path.is_file() and not path.name.endswith(".publish.attestation")
        }
        published_hashes = {
            entry["filename"]: entry["digests"]["sha256"] for entry in files
        }
        if local_hashes != published_hashes:
            raise ValueError(
                "{} published filenames or SHA-256 digests differ from verified inputs".format(
                    project
                )
            )


def validate_crate_release(
    data: dict[str, Any], crate: str, version: str = VERSION
) -> None:
    record = data.get("version", {})
    crate_name = record.get("crate")
    if crate_name is None:
        crate_metadata = data.get("crate")
        if isinstance(crate_metadata, str):
            crate_name = crate_metadata
        elif isinstance(crate_metadata, dict):
            crate_name = crate_metadata.get("id")
    if record.get("num") != version or crate_name != crate:
        raise ValueError("crates.io returned the wrong release for {}".format(crate))


def _retry(check, attempts: int = 20, interval: float = 5.0) -> None:
    last_error = None
    for attempt in range(attempts):
        try:
            check()
            return
        except (OSError, ValueError, urllib.error.URLError) as error:
            last_error = error
            if attempt + 1 < attempts:
                time.sleep(interval)
    raise RuntimeError(
        "public release verification did not converge: {}".format(last_error)
    )


def verify_public_release(
    server_bin_directory: Path | None,
    sparkless_directory: Path | None,
    version: str = VERSION,
    native_directory: Path | None = None,
    engine_version: str | None = None,
    product_directories: dict[str, Path] | None = None,
    testing_directory: Path | None = None,
    *,
    hosted_only: bool = False,
) -> None:
    component_version = engine_version or version
    is_split_graph = tuple(map(int, version.split("."))) >= (4, 19, 0)
    projects = (
        ["sparkless", "sparkless-testing"]
        if is_split_graph
        else ["sparkless-server-bin", "sparkless"]
    )
    if native_directory is not None:
        projects.insert(1, "sparkless-native")
    for project in projects:
        project_version = version if project == "sparkless" else component_version
        url = "https://pypi.org/pypi/{}/{}/json".format(project, project_version)
        local_directory = {
            "sparkless-server-bin": server_bin_directory,
            "sparkless": sparkless_directory,
            "sparkless-native": native_directory,
            "sparkless-testing": testing_directory,
        }[project]

        def check_pypi(
            project=project,
            url=url,
            local_directory=local_directory,
            project_version=project_version,
        ):
            validate_pypi_release(
                _fetch_json(url),
                project,
                version=project_version,
                local_directory=local_directory,
                hosted_only=hosted_only,
            )

        _retry(check_pypi)

    if product_directories:
        for project in PRODUCT_PYPI_PROJECTS_419:
            local_directory = product_directories.get(project)
            if local_directory is None:
                raise ValueError(
                    "missing local candidate directory for {}".format(project)
                )
            url = "https://pypi.org/pypi/{}/{}/json".format(project, component_version)

            def check_product(
                project=project, local_directory=local_directory, url=url
            ):
                data = _fetch_json(url)
                info = data.get("info", {})
                if (
                    info.get("version") != component_version
                    or info.get("name", "").lower().replace("_", "-") != project
                ):
                    raise ValueError(
                        "PyPI returned mismatched metadata for {}".format(project)
                    )
                local_hashes = {
                    path.name: hashlib.sha256(path.read_bytes()).hexdigest()
                    for path in local_directory.iterdir()
                    if path.is_file() and not path.name.endswith(".publish.attestation")
                }
                local_macos = (
                    macos_wheel_names(project, component_version)
                    if hosted_only
                    else set()
                )
                published_hashes = {
                    item.get("filename", ""): item.get("digests", {}).get("sha256", "")
                    for item in data.get("urls", [])
                    if item.get("filename") not in local_macos
                }
                if not local_hashes or local_hashes != published_hashes:
                    raise ValueError(
                        "{} published filenames or hashes differ from verified inputs".format(
                            project
                        )
                    )

            _retry(check_product)

    crates = CRATES + (
        PRODUCT_CRATES_419
        if tuple(map(int, component_version.split("."))) >= (4, 19, 0)
        else ()
    )
    for crate in crates:
        url = "https://crates.io/api/v1/crates/{}/{}".format(crate, component_version)

        def check_crate(url=url, crate=crate):
            validate_crate_release(_fetch_json(url), crate, version=component_version)

        _retry(check_crate)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", default=VERSION)
    parser.add_argument("--server-bin-directory", type=Path)
    parser.add_argument("--sparkless-directory", type=Path)
    parser.add_argument("--testing-directory", type=Path)
    parser.add_argument("--native-directory", type=Path)
    parser.add_argument("--connect-directory", type=Path)
    parser.add_argument("--server-base-directory", type=Path)
    parser.add_argument("--server-duckdb-directory", type=Path)
    parser.add_argument("--engine-version")
    parser.add_argument("--hosted-only", action="store_true")
    args = parser.parse_args(argv)
    is_split_graph = tuple(map(int, args.version.split("."))) >= (4, 19, 0)
    if is_split_graph:
        if args.server_bin_directory is not None:
            parser.error("4.19+ no longer publishes sparkless-server-bin")
        if args.testing_directory is None:
            parser.error("4.19+ release verification requires --testing-directory")
        if args.sparkless_directory is None:
            parser.error("4.19+ release verification requires --sparkless-directory")
    elif (args.server_bin_directory is None) != (args.sparkless_directory is None):
        parser.error("both local distribution directories must be provided together")
    try:
        product_directories = None
        if (
            args.connect_directory
            or args.server_base_directory
            or args.server_duckdb_directory
        ):
            if not (
                args.connect_directory
                and args.server_base_directory
                and args.server_duckdb_directory
            ):
                parser.error(
                    "the Connect, base-server, and DuckDB-server directories must be provided together"
                )
            product_directories = {
                "sparkless-connect": args.connect_directory,
                "sparkless-server": args.server_base_directory,
                "sparkless-server-duckdb": args.server_duckdb_directory,
            }
        verify_public_release(
            args.server_bin_directory,
            args.sparkless_directory,
            args.version,
            args.native_directory,
            args.engine_version,
            product_directories,
            testing_directory=args.testing_directory,
            hosted_only=args.hosted_only,
        )
    except (OSError, RuntimeError, ValueError, urllib.error.URLError) as error:
        print("public release verification failed: {}".format(error))
        return 1
    if args.server_bin_directory is None:
        print(
            "verified {} public PyPI inventories and crates.io releases".format(
                args.version
            )
        )
    else:
        print(
            "verified {} PyPI file hashes and crates.io release artifacts".format(
                args.version
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
