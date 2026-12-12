"""Native shim tests: requires C compiler and UMDK headers, not liburma/hardware."""
import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest


class CtpPriorityTests(unittest.TestCase):
    def test_native_priority_selection_and_resource_cleanup(self):
        include = os.environ.get("UMDK_INCLUDE_DIR")
        if not include:
            self.skipTest("set UMDK_INCLUDE_DIR to the directory containing urma_api.h")
        compiler = shutil.which(os.environ.get("CC", "cc"))
        if not compiler:
            self.skipTest("C compiler unavailable")
        root = pathlib.Path(__file__).resolve().parents[2]
        native = root / "src/p2p/urma/native"
        with tempfile.TemporaryDirectory() as directory:
            binary = pathlib.Path(directory) / "ctp-priority-test"
            subprocess.run([
                compiler, "-std=gnu11", "-Wall", "-Wextra", "-Werror",
                "-ffunction-sections", "-fdata-sections", "-I", include,
                str(native / "shim.c"), str(native / "tests/ctp_priority.c"),
                "-Wl,--gc-sections", "-ldl", "-o", str(binary),
            ], check=True)
            result = subprocess.run([str(binary)], check=True, text=True, capture_output=True)
            self.assertIn("8 regression scenarios passed", result.stdout)


if __name__ == "__main__":
    unittest.main()
