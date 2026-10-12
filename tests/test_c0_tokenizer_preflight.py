"""Overflow stays visible and frozen document encoding preserves shared inputs."""
import copy
import unittest
import subprocess
import tempfile
from pathlib import Path
from unittest.mock import patch

from scripts import c0_tokenizer_preflight as preflight
from scripts.stage1_candidates import CANDIDATES
from scripts.stage1_embeddings import EmbeddingAdapter


def chunk(raw="  가\t나\n ", ordinal=0):
    return dict(chunk_id=f"chunk-{ordinal}", document_id="document", boundary_type="page",
                boundary_identity=1, character_length=len(raw), raw_text=raw)


class Tokenizer:
    def __init__(self, length=3):
        self.length, self.calls = length, []

    def __call__(self, text, **kwargs):
        self.calls.append((text, kwargs))
        return dict(input_ids=[1] * self.length, attention_mask=[1] * self.length)


class PreflightTests(unittest.TestCase):
    def test_cap_inclusive_and_overflow_retained(self):
        chunks = [chunk()]
        for length, readiness, overflow in [(8192, "READY", 0), (8193, "BLOCKED", 1)]:
            tokenizer = Tokenizer(length)
            result = preflight.measure(CANDIDATES["bge-m3"], tokenizer, chunks)
            self.assertEqual(result["token_lengths"], [length])
            self.assertEqual(result["summary"]["overflow_count"], overflow)
            self.assertEqual(result["summary"]["input_readiness"], readiness)
            self.assertIs(tokenizer.calls[0][1]["truncation"], False)

    def test_document_encoding_matches_frozen_adapter_without_model(self):
        chunks = [chunk()]
        original = copy.deepcopy(chunks)
        for candidate in CANDIDATES.values():
            tokenizer = Tokenizer()
            preflight.measure(candidate, tokenizer, chunks)
            adapter = object.__new__(EmbeddingAdapter)
            adapter.candidate, adapter.tokenizer = candidate, tokenizer
            adapter.prepare(chunks[0]["raw_text"], query=False)
            self.assertEqual(tokenizer.calls[0], tokenizer.calls[1])
        self.assertEqual(chunks, original)

    def test_order_and_raw_identity_are_not_interchangeable(self):
        chunks = [chunk(" A ", 0), chunk("B", 1)]
        first = preflight.measure(CANDIDATES["bge-m3"], Tokenizer(), chunks)
        reversed_result = preflight.measure(CANDIDATES["bge-m3"], Tokenizer(), chunks[::-1])
        self.assertNotEqual(first["checked_input_sha256"], reversed_result["checked_input_sha256"])
        changed = copy.deepcopy(chunks)
        changed[0]["raw_text"] = "A"
        self.assertNotEqual(preflight.raw_identity(chunks), preflight.raw_identity(changed))

    def test_p95_ties_and_incomplete_coverage(self):
        chunks = [chunk(ordinal=i) for i in range(20)]
        summary = preflight.summarize(chunks, list(range(1, 19)) + [100, 100], 8192)
        self.assertEqual(summary["p95_tokens"], 100)
        self.assertEqual(summary["max_token_chunk"]["chunk_id"], "chunk-18")
        with self.assertRaises(ValueError):
            preflight.summarize(chunks, [1], 8192)


class RevisionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.git("init", "-q")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.invalid")
        (self.root / "scripts").mkdir()
        self.protected = self.root / "scripts/c0_chunker.py"
        self.protected.write_text("frozen")
        self.git("add", ".")
        self.git("commit", "-qm", "baseline")
        self.revision = self.git("rev-parse", "HEAD").strip()
        self.pin = patch.object(preflight, "C0_REVISION", self.revision)
        self.pin.start()
        self.addCleanup(self.pin.stop)

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True,
                                       stderr=subprocess.STDOUT)

    def descendant(self):
        (self.root / "README.md").write_text("later evidence")
        self.git("add", ".")
        self.git("commit", "-qm", "descendant")

    def test_equal_head_unchanged(self):
        preflight.validate_revision(self.root)

    def test_descendant_unchanged(self):
        self.descendant()
        preflight.validate_revision(self.root)

    def test_descendant_modified(self):
        self.descendant()
        self.protected.write_text("changed")
        with self.assertRaisesRegex(ValueError, "protected files"):
            preflight.validate_revision(self.root)
        self.git("add", ".")
        self.git("commit", "-qm", "changed protected")
        with self.assertRaisesRegex(ValueError, "protected files"):
            preflight.validate_revision(self.root)

    def test_missing_revision(self):
        with patch.object(preflight, "C0_REVISION", "0" * 40):
            with self.assertRaisesRegex(ValueError, "does not exist"):
                preflight.validate_revision(self.root)

    def test_non_ancestor(self):
        self.git("checkout", "--orphan", "unrelated")
        self.git("commit", "-qm", "unrelated")
        with self.assertRaisesRegex(ValueError, "not an ancestor"):
            preflight.validate_revision(self.root)

    def test_wrong_report_revision(self):
        with self.assertRaisesRegex(ValueError, "wrong report"):
            preflight.validate_report_identity({"c0_revision": "0" * 40})

    def test_artifact_mismatch(self):
        output = self.root / "evaluation/chunked/pilot-v0.1/c0"
        (output / "chunks").mkdir(parents=True)
        (output / "chunks/common.json").write_text("[]")
        with patch.object(preflight.c0, "ROOT", self.root), patch.object(preflight.c0, "OUTPUT", output):
            with self.assertRaisesRegex(ValueError, "artifact identity mismatch"):
                preflight.validate_report_identity({"c0_revision": self.revision,
                                                   "c0_artifact": {"sha256": "0" * 64}})


class ProtectedScopeTests(unittest.TestCase):
    """validate_revision protects every frozen path; only evaluation/corpus/school-v1 is exempt.

    Runs the real function against a temporary Git repository that holds one file under
    each protected path. Nothing in the real repository is read or written.
    """

    FROZEN = (
        "scripts/c0_chunker.py", "scripts/p0_parser.py", "scripts/stage1_candidates.py",
        "evaluation/chunked/pilot-v0.1/c0/chunk-report.json",
        "evaluation/parsed/pilot-v0.1/parse-report.json",
        "evaluation/corpus/pilot-v0.1/manifest.jsonl",
        "evaluation/corpus/pilot-v0.1/corpus-scope.yaml",
        "evaluation/datasets/golden-v1.jsonl",
        "requirements-stage1.lock", "requirements-p0.lock",
    )

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.git("init", "-q")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.invalid")
        for name in self.FROZEN:
            self.write(name, f"frozen {name}\n")
        self.git("add", ".")
        self.git("commit", "-qm", "C0")
        self.base = self.git("rev-parse", "HEAD").strip()
        pin = patch.object(preflight, "C0_REVISION", self.base)
        pin.start()
        self.addCleanup(pin.stop)

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True,
                                       stderr=subprocess.STDOUT)

    def write(self, name, text):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def append(self, name):
        with (self.root / name).open("a") as stream:
            stream.write("changed\n")

    def delete(self, name):
        (self.root / name).unlink()

    def error(self, mutate, committed=False):
        """Apply `mutate`, optionally commit it, and return validate_revision's error or None."""
        self.git("reset", "-q", "--hard", self.base)
        self.git("clean", "-qfd")
        mutate()
        if committed:
            self.git("add", ".")
            self.git("commit", "-qm", "later work")
        try:
            preflight.validate_revision(self.root)
        except ValueError as exc:
            return str(exc)
        return None

    def test_unchanged_frozen_inputs_pass(self):
        self.assertIsNone(self.error(lambda: None))

    def test_school_v1_is_outside_the_frozen_scope(self):
        files = ("manifest.jsonl", "corpus-scope.yaml", "index-exclusions.jsonl",
                 "serving-policy.json", "raw/9382714/a.pdf")

        def add():
            for name in files:
                self.write(f"evaluation/corpus/school-v1/{name}", "later corpus\n")

        def add_then_change():
            add()
            self.git("add", ".")
            self.git("commit", "-qm", "add")
            self.append("evaluation/corpus/school-v1/manifest.jsonl")

        self.assertIsNone(self.error(add))
        self.assertIsNone(self.error(add, committed=True))
        self.assertIsNone(self.error(add_then_change, committed=True))

    def test_every_other_corpus_path_is_still_protected(self):
        manifest = "evaluation/corpus/pilot-v0.1/manifest.jsonl"
        cases = {
            "pilot manifest modified": (lambda: self.append(manifest), False),
            "pilot manifest modified and committed": (lambda: self.append(manifest), True),
            "pilot manifest deleted": (lambda: self.delete(manifest), False),
            "pilot manifest deleted and committed": (lambda: self.delete(manifest), True),
            "tracked file added to pilot-v0.1": (
                lambda: self.write("evaluation/corpus/pilot-v0.1/extra.txt", "x"), True),
            "sibling corpus added": (
                lambda: self.write("evaluation/corpus/other-v1/manifest.jsonl", "x"), True),
            "tracked file directly under evaluation/corpus": (
                lambda: self.write("evaluation/corpus/NOTE.md", "x"), True),
            # The exemption is the school-v1 directory, not a name prefix.
            "directory named like school-v1": (
                lambda: self.write("evaluation/corpus/school-v1-draft/manifest.jsonl", "x"), True),
            "directory school-v10": (
                lambda: self.write("evaluation/corpus/school-v10/manifest.jsonl", "x"), True),
        }
        for name, (mutate, committed) in cases.items():
            with self.subTest(name):
                self.assertEqual(self.error(mutate, committed), "protected files differ from frozen C0 revision")

    def test_every_non_corpus_frozen_path_is_still_protected(self):
        for name in self.FROZEN:
            if name.startswith("evaluation/corpus/"):
                continue
            for committed in (False, True):
                with self.subTest(name, committed=committed):
                    self.assertEqual(self.error(lambda: self.append(name), committed),
                                     "protected files differ from frozen C0 revision")
            with self.subTest(name, deleted=True):
                self.assertEqual(self.error(lambda: self.delete(name)),
                                 "protected files differ from frozen C0 revision")

    def test_school_v1_change_does_not_hide_a_protected_change(self):
        def both():
            self.write("evaluation/corpus/school-v1/manifest.jsonl", "later corpus\n")
            self.append("evaluation/datasets/golden-v1.jsonl")

        self.assertEqual(self.error(both, committed=True),
                         "protected files differ from frozen C0 revision")


if __name__ == "__main__":
    unittest.main()
