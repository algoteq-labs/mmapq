"""Negative controls for the cross-repository publication gates."""
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


class Publication(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.core = self.root / 'mmapq'
        self.rs = self.root / 'mmapq-rs'
        self.py = self.root / 'mmapq-py'
        (self.core / 'scripts').mkdir(parents=True)
        (self.core / 'include').mkdir()
        (self.rs / 'src').mkdir(parents=True)
        self.py.mkdir()

    def gate(self, name, *args):
        gate = self.core / 'scripts' / name
        shutil.copy(Path('scripts') / name, gate)
        return subprocess.run(['bash', gate, *args], capture_output=True, text=True)

    def test_symbols(self):
        (self.rs / 'src/ffi.rs').write_text('extern "C" {\n    pub fn probe();\n}\n')
        (self.py / 'setup.py').write_text('ffi.cdef("""\nint probe(void);\n""")\n')
        header = self.core / 'include/public.h'
        for decl, rc in [('int probe(void);', 0), ('/* int probe(void); */', 1),
                         ('#if 0\nint probe(void);\n#endif', 1), ('int probe;', 1)]:
            with self.subTest(decl=decl):
                header.write_text(decl + '\n')
                self.assertEqual(self.gate('check_binding_symbols.sh').returncode, rc)
        # A setup.py with no ffi.cdef block yields no declarations: refused,
        # never read as "nothing to check".
        header.write_text('int probe(void);\n')
        (self.py / 'setup.py').write_text('int probe(void);\n')
        self.assertEqual(self.gate('check_binding_symbols.sh').returncode, 1)

    def test_urls(self):
        for name in ['mmapq/include/mmap_platform.h', 'mmapq/CMakeLists.txt', 'mmapq-rs/Cargo.toml',
                     'mmapq-rs/README.md', 'mmapq-py/README.md', 'mmapq-py/.gitmodules',
                     'mmapq-py/src/mmapq/_version.py', 'mmapq-py/pyproject.toml', 'mmapq-py/setup.py']:
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(Path('..') / name, self.root / name)
        valid = 'URL = ../mmapq.git\n'
        for urls, rc in [(valid, 0), ('URL = https://example.invalid/core.git\n', 1),
                         ('', 1), (valid * 2, 1)]:
            with self.subTest(urls=urls):
                (self.rs / '.gitmodules').write_text('[submodule "c"]\npath = c\n' + urls)
                r = self.gate('check_published_urls.sh')
                self.assertEqual(r.returncode, rc, r)

    def test_rust_examples(self):
        shutil.copy("include/PUBLIC_HEADERS", self.core / "include")
        (self.rs / 'Cargo.toml').write_text('[package]\nname="mmapq"\nversion="0.1.0"\n')
        (self.rs / 'src/lib.rs').touch()
        bad, good = self.rs / 'bad.md', self.rs / 'good.md'
        for path, body in [(bad, 'missing_function();'), (good, '')]:
            path.write_text('''```rust
fn main() { %s }
```
''' % body)
        for pair in [(good, good), (bad, good), (good, bad)]:
            with self.subTest(pair=pair):
                r = self.gate('check_readme_examples.sh', *pair)
                failed = int(bad in pair)
                self.assertEqual(r.returncode, failed, r)
                self.assertIn(f'PASS={2-failed} FAIL={failed} SKIP=0 GATE_SKIP=0 TOTAL=2', r.stdout)


if __name__ == '__main__':
    unittest.main(verbosity=2)
