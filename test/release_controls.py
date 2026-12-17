"""Run from the core root after make mktsim. Never edit the checkout."""
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


class Controls(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_scan(self):
        (self.root / "q").mkdir()
        for flags in (["-O0"], ["-O3", "-DNDEBUG"]):
            binary = self.root / "scan"
            subprocess.run(["gcc", "-std=gnu11", "-D_GNU_SOURCE", *flags, "-Iinclude",
                            "-Isrc", "test/directory_scan_probe.c", "src/queue_files.c",
                            "-Wl,--wrap=readdir", "-o", binary], check=True)
            subprocess.run([binary, self.root], check=True)

    def test_log(self):
        def load(path, expected):
            p = subprocess.run(["torture/mktsim/mktsim", "gwload", path], capture_output=True)
            self.assertEqual(p.returncode, expected, p)
            return p.stdout

        f = self.root / "log"
        load(f, 0)
        prefix = b"GAPLANE 7\n"
        f.write_bytes(prefix + b"GAPAPPEND 1")
        load(f, 0)
        self.assertEqual(f.read_bytes(), prefix)
        for line in [b"X"*300, b"GAPEND junk", b"GAPCOMMIT 3x", b"GAPLANE 7\x00bad",
                     b"GAPUNCOMMITTED", b"GAPCOMMIT 18446744073709551616", b"GAPLANE 256"]:
            with self.subTest(line=line):
                data = prefix + line + b"\nGAPCOMMIT 42\n"
                f.write_bytes(data)
                load(f, 2)
                self.assertEqual(f.read_bytes(), data)
        load(self.root, 2)
        f.write_bytes(prefix + b"GAPAPPEND 1 64 8\nGAPUNCOMMITTED 1 64\nGAPEND\nGAPCOMMIT 1\n")
        self.assertIn(b"appends=1 commits=1 discards=0 last_lane=7", load(f, 0))

if __name__ == "__main__":
    unittest.main(verbosity=2)
