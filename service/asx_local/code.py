"""
The pipeline and dashboard code that the builds run, kept on the data disk so it can be
updated from the notebooks without going through GitHub.

  <code_dir>/pipeline, <code_dir>/dashboard   what the builds run
  <code_dir>.prev                             the version before the last change (for undo)
  <code_dir>/.source.json                     where the current version came from

Two ways in, last one wins:
  - a deploy from GitHub with different pipeline/dashboard files than last time: the image's
    copy replaces the disk's at start-up
  - "Publish my changes" in the notebook: the changed files replace the disk's copy now
"""

import hashlib
import json
import os
import shutil
import tarfile
import time
from pathlib import Path, PurePosixPath

PARTS = ("pipeline", "dashboard")
ALLOWED_SUFFIXES = {".py", ".html", ".json", ".css", ".js", ".csv", ".txt"}
SKIP = {"__pycache__", "output"}


def _files(base):
    out = {}
    for part in PARTS:
        for f in sorted((base / part).rglob("*")) if (base / part).exists() else []:
            rel = f.relative_to(base)
            if f.is_file() and not (SKIP & set(rel.parts)) and f.suffix in ALLOWED_SUFFIXES:
                out[rel.as_posix()] = f
    return out


def file_hash(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def tree_hash(base):
    h = hashlib.sha256()
    for rel, f in _files(base).items():
        h.update(rel.encode() + b"\0" + file_hash(f).encode() + b"\n")
    return h.hexdigest()


def _writable(d):
    for f in Path(d).rglob("*"):
        try:
            f.chmod(0o755 if f.is_dir() else 0o644)
        except OSError:
            pass


class CodeStore:
    def __init__(self, code_dir, image_dir):
        self.dir = Path(code_dir)
        self.prev = self.dir.with_name(self.dir.name + ".prev")
        self.image = Path(image_dir)

    # ------------------------------------------------------------ info
    def source(self):
        try:
            return json.loads((self.dir / ".source.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}

    def manifest(self):
        return {rel: file_hash(f) for rel, f in _files(self.dir).items()}

    # ------------------------------------------------------------ start-up
    def sync_from_image(self):
        """At start-up: use the image's code if this is a new deploy with different code
        (or the first start). Otherwise keep the disk's copy (it may have notebook changes)."""
        img = tree_hash(self.image)
        src = self.source()
        if self.dir.exists() and src.get("image_hash") == img:
            return "kept"
        new = self._fresh_dir()
        for rel, f in _files(self.image).items():
            (new / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(f, new / rel)
        _writable(new)
        self._write_source(new, {"from": "GitHub deploy", "image_hash": img})
        self._swap(new)
        return "from image"

    # ------------------------------------------------------------ notebook publish
    def publish(self, tar_path):
        """Overlay the uploaded files on the current code, check every .py compiles, then
        switch over. Raises ValueError (nothing changed) if anything is wrong."""
        new = self._fresh_dir()
        if self.dir.exists():
            shutil.copytree(self.dir, new, dirs_exist_ok=True)
        _writable(new)                        # source files may be read-only; ours mustn't be
        changed = []
        with tarfile.open(tar_path) as tf:
            members = [m for m in tf.getmembers() if m.isfile()]
            for m in members:
                p = PurePosixPath(m.name)
                if (p.is_absolute() or ".." in p.parts or not p.parts or p.parts[0] not in PARTS
                        or p.suffix not in ALLOWED_SUFFIXES):
                    shutil.rmtree(new, ignore_errors=True)
                    raise ValueError(f"Not a pipeline or dashboard file: {m.name}")
            tf.extractall(new, members=members, filter="data")
            changed = [m.name for m in members]
        errors = []
        for rel in changed:
            if rel.endswith(".py"):
                try:
                    compile((new / rel).read_bytes(), rel, "exec")     # checks only; writes nothing
                except SyntaxError as e:
                    errors.append(f"{rel}, line {e.lineno}: {e.msg}")
        if errors:
            shutil.rmtree(new, ignore_errors=True)
            raise ValueError("Python errors, nothing changed:\n  " + "\n  ".join(errors))
        src = self.source()
        self._write_source(new, {"from": "notebook", "image_hash": src.get("image_hash"),
                                 "files": changed})
        self._swap(new)
        return changed

    def undo(self):
        if not self.prev.exists():
            raise ValueError("There's no earlier version to go back to")
        tmp = self.dir.with_name(self.dir.name + ".undo")
        shutil.rmtree(tmp, ignore_errors=True)
        os.replace(self.dir, tmp)
        os.replace(self.prev, self.dir)
        os.replace(tmp, self.prev)            # undo again = redo
        return self.source()

    # ------------------------------------------------------------ helpers
    def _fresh_dir(self):
        new = self.dir.with_name(self.dir.name + ".new")
        shutil.rmtree(new, ignore_errors=True)
        new.mkdir(parents=True)
        return new

    @staticmethod
    def _write_source(d, info):
        info["at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        (d / ".source.json").write_text(json.dumps(info, indent=1), encoding="utf-8")

    def _swap(self, new):
        shutil.rmtree(self.prev, ignore_errors=True)
        if self.dir.exists():
            os.replace(self.dir, self.prev)
        os.replace(new, self.dir)
