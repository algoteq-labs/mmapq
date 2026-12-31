"""Negative controls for the cross-repository publication gates."""
import os
import shutil
import subprocess
import tempfile
import threading
import time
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

    def test_wrapper_ref(self):
        """CI takes the wrapper branch of the same batch, and waits for it if it is not there yet."""
        base, sha, old = self.root / 'remote', '1' * 40, '2' * 40
        remote = base / 'mmapq-rs.git'
        git = ['git', '-c', 'user.name=t', '-c', 'user.email=t@t', '-C', str(remote)]
        subprocess.run(['git', 'init', '-q', '--bare', str(remote)], check=True)

        def push(branch, gitlink):
            tree = subprocess.run([*git, 'mktree', '--missing'], input=f'160000 commit {gitlink}\tc\n',
                                  capture_output=True, text=True, check=True).stdout.strip()
            commit = subprocess.run([*git, 'commit-tree', '-m', 'x', tree], capture_output=True, text=True, check=True).stdout.strip()
            subprocess.run([*git, 'update-ref', f'refs/heads/{branch}', commit], check=True)

        def ref(event='push', name='main', head='', target='', limit='0'):
            env = dict(os.environ, EVENT=event, REF_NAME=name, HEAD_REF=head, BASE_REF=target, SHA=sha,
                       WRAPPER_BASE=base.as_uri(), WAIT_STEP='0.1', WAIT_MAX=limit)
            r = subprocess.run(['bash', '.github/wrapper_ref.sh', 'mmapq-rs'], env=env, capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r)
            return r.stdout, '::warning::' in r.stderr

        push('main', old)
        self.assertEqual(ref(), ('main\n', False))
        self.assertEqual(ref(name='v1.2.3'), ('main\n', False))
        self.assertEqual(ref(event='pull_request', name='7/merge', head='topic', target='main'), ('main\n', False))
        push('topic', old)
        self.assertEqual(ref(event='pull_request', name='7/merge', head='topic', target='main'), ('topic\n', False))
        self.assertEqual(ref(name='ci-check/a'), ('main\n', True))             # never came
        push('ci-check/a', old)
        self.assertEqual(ref(name='ci-check/a'), ('ci-check/a\n', True))       # still an earlier round's
        for there in (True, False):                                           # comes while CI waits
            if not there:
                subprocess.run([*git, 'update-ref', '-d', 'refs/heads/ci-check/a'], check=True)
            t = threading.Thread(target=lambda: (time.sleep(1), push('ci-check/a', sha)))
            t.start()
            self.assertEqual(ref(name='ci-check/a', limit='30'), ('ci-check/a\n', False))
            t.join()

        # A lookup that fails is not "no such branch": the first `fail` of them
        # end as they do when GitHub does not answer.
        fake = self.root / 'fake'
        fake.mkdir()
        (fake / 'git').write_text(f"""#!/bin/bash
if [ "$1" = ls-remote ] && [ "$(cat {fake}/fail)" -gt 0 ]; then echo $(($(cat {fake}/fail) - 1)) > {fake}/fail; exit 128; fi
exec {shutil.which('git')} "$@"
""")
        (fake / 'git').chmod(0o755)

        def failing(fail, **kw):
            (fake / 'fail').write_text(str(fail))
            env = {**os.environ, 'PATH': f"{fake}:{os.environ['PATH']}", 'EVENT': 'push', 'HEAD_REF': '', 'BASE_REF': '',
                   'SHA': sha, 'WRAPPER_BASE': base.as_uri(), 'WAIT_STEP': '0.1', 'WAIT_MAX': '0', **kw}
            r = subprocess.run(['bash', '.github/wrapper_ref.sh', 'mmapq-rs'], env=env, capture_output=True, text=True)
            return r.returncode, r.stdout

        batch, pull = dict(REF_NAME='ci-check/a'), dict(EVENT='pull_request', REF_NAME='7/merge', HEAD_REF='topic', BASE_REF='main')
        self.assertEqual(failing(99, **batch), (0, 'ci-check/a\n'))   # already found by the wait: no second lookup
        self.assertEqual(failing(2, **pull), (0, 'topic\n'))          # tried again
        self.assertEqual(failing(99, **pull), (1, ''))                # not main


if __name__ == '__main__':
    unittest.main(verbosity=2)
