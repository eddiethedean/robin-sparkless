"""Tests for portable native-wheel dependency checks."""

from __future__ import annotations

import unittest
from pathlib import Path
import tempfile
from unittest.mock import patch
import zipfile

from verify_wheel_runtime import _check_wheel, _missing_shared_libraries


class LinuxDependencyCheckTests(unittest.TestCase):
    @patch("verify_wheel_runtime.platform.machine", return_value="x86_64")
    def test_dual_tag_order_does_not_change_the_required_platforms(self, _machine):
        first, second = "manylinux2014_x86_64", "manylinux_2_17_x86_64"
        with tempfile.TemporaryDirectory() as directory:
            wheel = (
                Path(directory)
                / f"sparkless_native-4.20.1-cp311-abi3-{second}.{first}.whl"
            )
            with zipfile.ZipFile(wheel, "w") as archive:
                archive.writestr(
                    "native.dist-info/WHEEL",
                    f"Tag: cp311-abi3-{first}\nTag: cp311-abi3-{second}\n",
                )
            _check_wheel(wheel, f"{first}.{second}", "x86_64")
            for mismatch in (first, f"{first}.{first}", f"{first}.win_amd64"):
                with self.assertRaisesRegex(ValueError, "expected platform"):
                    _check_wheel(wheel, mismatch, "x86_64")

    def test_ignores_python_api_symbols_reported_by_musl_ldd(self) -> None:
        output = """
        /lib/ld-musl-x86_64.so.1 (0x7fa8bee1f000)
        Error relocating sparkless/_native.abi3.so: PyTuple_GetItem: symbol not found
        """
        self.assertEqual(_missing_shared_libraries(output), [])

    def test_reports_missing_shared_libraries_on_glibc_and_musl(self) -> None:
        output = """
        libzstd.so.1 => not found
        Error loading shared library libarrow.so: No such file or directory (needed by _native.abi3.so)
        """
        self.assertEqual(
            _missing_shared_libraries(output),
            [
                "libzstd.so.1 => not found",
                "Error loading shared library libarrow.so: No such file or directory (needed by _native.abi3.so)",
            ],
        )


if __name__ == "__main__":
    unittest.main()
