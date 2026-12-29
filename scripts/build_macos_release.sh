#!/usr/bin/env bash
# Build, exercise and inventory the Mac portion of the current release. No uploads.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
[[ "$(uname -sm)" == "Darwin arm64" ]] || { echo "Use an Apple Silicon Mac with Rosetta" >&2; exit 1; }
revision="$(git rev-parse HEAD)"
[[ -z "$(git status --porcelain)" ]] || { echo "Use a clean checkout" >&2; exit 1; }
python3.11 scripts/check_release_versions.py
: "${MACOS_INTEL_PY311:?Set the path to an Intel Python 3.11 interpreter}"
: "${MACOS_INTEL_PY314:?Set the path to an Intel Python 3.14 interpreter}"
unset PYTHONPATH SPARKLESS_QUACK_EXTENSION_BINARY
export PYTHONNOUSERSITE=1
export PIP_DISABLE_PIP_VERSION_CHECK=1
cache="${MACOS_CARGO_ROOT:-$PWD/target/macos-cargo}"
[[ "$cache" = /* ]] || { echo "Use an absolute MACOS_CARGO_ROOT" >&2; exit 1; }
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}"
mkdir -p target/macos-release
work="$(mktemp -d "$PWD/target/macos-release/$revision.XXXXXX")"
dist="$work/dist"
echo "macOS candidate directory: $dist"
mkdir -p "$dist/native" "$dist/server-base" "$dist/server-duckdb"
python3.11 -m venv "$work/build"
py="$work/build/bin/python"
maturin_spec=$("$py" -c 'import tomllib; print(tomllib.load(open("python/native/pyproject.toml", "rb"))["build-system"]["requires"][0])')
"$py" -m pip install build twine 'setuptools>=77' wheel "$maturin_spec"
"$py" -m pip install --require-hashes -r tests/connect/client-py311.lock
for project in python python/connect; do
    "$py" -m build --wheel --outdir "$work/support" "$project"
done
api=("$work"/support/sparkless-*.whl)
connect=("$work"/support/sparkless_connect-*.whl)

for arch in aarch64 x86_64; do
    if [[ "$arch" == aarch64 ]]; then
        deployment=11.0
        tag=macosx_11_0_arm64
        runtimes=(python3.11 python3.14)
    else
        deployment=10.12
        tag=macosx_10_12_x86_64
        runtimes=("$MACOS_INTEL_PY311" "$MACOS_INTEL_PY314")
    fi
    MACOSX_DEPLOYMENT_TARGET="$deployment" CARGO_TARGET_DIR="$cache-target" \
        "$work/build/bin/maturin" build --locked --release --target "$arch-apple-darwin" \
        --manifest-path python/native/Cargo.toml -i python3.11 --out "$dist/native"
    native=("$dist/native"/*-"$tag".whl)
    for i in 0 1; do
        runtime="${runtimes[$i]}"
        version=$("$runtime" -c 'import sys; print("%d.%d" % sys.version_info[:2])')
        if [[ "$i" == 0 ]]; then test "$version" = 3.11; else test "$version" = 3.14; fi
        envdir="$work/$arch-$version"
        "$runtime" -m venv "$envdir"
        "$envdir/bin/python" -m pip install --no-index "${native[0]}" "${api[0]}" "${connect[0]}"
        "$envdir/bin/python" -m pip check
        "$envdir/bin/python" scripts/verify_wheel_runtime.py --wheel "${native[0]}" \
            --api-wheel "${api[0]}" --machine "$arch" --platform-tag "$tag"
    done
done

"$py" scripts/fetch_duckdb_quack_extension.py --platform osx_arm64 --output "$work/quack.duckdb_extension"
for product in base duckdb; do
    project=server
    if [[ "$product" == duckdb ]]; then
        project=server-duckdb
        export SPARKLESS_QUACK_EXTENSION_BINARY="$work/quack.duckdb_extension"
    fi
    export CARGO_TARGET_DIR="$cache-$product"
    MACOSX_DEPLOYMENT_TARGET=14.0 cargo build --locked --release -p "sparkless-$project" \
        --no-default-features --features http,connect
    SPARKLESS_SERVER_BINARY="$CARGO_TARGET_DIR/release/sparkless-$project" \
        SPARKLESS_SERVER_WHEEL_PLATFORM=macosx_14_0_arm64 \
        "$py" -m pip wheel --no-deps --no-build-isolation --wheel-dir "$dist/server-$product" "python/$project"
    wheel=("$dist/server-$product"/*.whl)
    "$py" scripts/verify_server_bin_wheel.py --wheel "${wheel[0]}" --product "$product" \
        --project "python/$project/pyproject.toml" --dependency-wheel "${connect[0]}" \
        --platform macosx_14_0_arm64 --connect --connect-client --client-python "$py"
done

"$py" -m twine check "$dist"/*/*.whl
test "$(git rev-parse HEAD)" = "$revision"
test -z "$(git status --porcelain)"
"$py" scripts/verify_candidate_inventory.py --macos-only --dist "$dist"
echo "Verified macOS wheels in $dist"
