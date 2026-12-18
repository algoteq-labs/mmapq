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
        for data in [b"GAPAPPEND 1 64 8\n", prefix + b"GAPAPPEND 18446744073709551615 64 8\n",
                     prefix + b"GAPAPPEND 2305843009213693952 64 8\n",
                     prefix + b"GAPAPPEND 999999999 64 8\n", prefix + b"GAPCOMMIT 18446744073709551615\n"]:
            with self.subTest(data=data):
                f.write_bytes(data)
                load(f, 2)
                self.assertEqual(f.read_bytes(), data)
        load(self.root, 2)
        f.write_bytes(prefix + b"GAPAPPEND 1 64 8\nGAPUNCOMMITTED 1 64\nGAPEND\nGAPCOMMIT 1\n")
        self.assertIn(b"appends=1 commits=1 discards=0 last_lane=7", load(f, 0))

    def test_nm(self):
        (self.root / "scripts").mkdir()
        gate = self.root / "scripts/api_surface.sh"
        shutil.copy("scripts/api_surface.sh", gate)
        for data in [b"not an archive", b"!<arch>\n"]:
            (self.root / "libmmapq.a").write_bytes(data)
            r = subprocess.run(["bash", gate, "--linker"], capture_output=True)
            self.assertNotEqual(r.returncode, 0, r)

    def test_fence(self):
        doc = self.root / "README.md"
        for close, expected in [("\n```", 0), ("", 1)]:
            doc.write_text("```bash\necho ok\n```\n```c\nint x;" + close + "\n")
            r = subprocess.run(["bash", "scripts/check_readme_examples.sh", doc], capture_output=True)
            self.assertEqual(r.returncode, expected, r)
            if expected:
                self.assertIn(b"unterminated", r.stdout + r.stderr)

    def test_model_names(self):
        for args in [["no_such_row"], ["current", "no_such_row"], ["--quick", "typo"]]:
            r = subprocess.run(["bash", "doc/model/check.sh", *args], capture_output=True, timeout=10)
            self.assertEqual(r.returncode, 2, r)
            self.assertIn(b"invalid selection", r.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
