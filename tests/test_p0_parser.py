"""P0 baseline parser tests.

Unit tests drive the real subprocess and extraction code through stub tools so
they need neither Poppler nor pyhwp. The corpus integration test needs both and
skips when the frozen versions are unavailable.
"""

import hashlib
import json
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts import p0_parser

CORPUS = p0_parser.ROOT / "evaluation/corpus/pilot-v0.1"

# A stub standing in for `pdftotext -layout <source> -`; it answers with the
# canned pages recorded next to the raw source and ignores layout entirely.
FAKE_PDFTOTEXT = """#!{python}
import sys
source = sys.argv[-2]
sys.stdout.write(open(source + ".out", encoding="utf-8").read())
"""

# A stub standing in for the interpreter that owns pyhwp: it answers `ls` and
# `models --json` from the canned streams recorded next to the raw source.
FAKE_HWP_PYTHON = """#!{python}
import json, sys
# argv is [stub, "-c", entry, *hwp5proc arguments] under the shebang.
args = sys.argv[3:]
source = args[-2] if args[0] == "models" else args[1]
canned = json.load(open(source + ".out", encoding="utf-8"))
if args[0] == "ls":
    sys.stdout.write("DocInfo\\n" + "".join(s + "\\n" for s in canned["streams"]))
else:
    sys.stdout.write(json.dumps(canned[args[-1]], ensure_ascii=False))
"""

# A stub whose output changes between calls, so determinism can be observed.
UNSTABLE_PDFTOTEXT = """#!{python}
import sys
counter = sys.argv[-2] + ".calls"
try:
    seen = int(open(counter, encoding="utf-8").read())
except OSError:
    seen = 0
open(counter, "w", encoding="utf-8").write(str(seen + 1))
sys.stdout.write("page %d\\f" % seen)
"""

FAILING_PDFTOTEXT = """#!{python}
import sys
sys.stderr.write("Error: Permission Error\\n")
raise SystemExit(1)
"""


def executable(directory, name, body):
    path = Path(directory) / name
    path.write_text(body.format(python=sys.executable), encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return str(path)


class CorpusFixture:
    """A minimal corpus package whose raw sources carry canned parser output."""

    def __init__(self, directory):
        self.root = Path(directory) / "corpus"
        (self.root / "raw").mkdir(parents=True)
        (self.root / "corpus-scope.yaml").write_text(
            "corpus_version: fixture-v0\n", encoding="utf-8")
        self.records = []

    def add(self, document_id, source_type, *, canned=None, payload=b"raw-bytes",
            present=True, sha256=None):
        name = f"{document_id}.bin"
        path = self.root / "raw" / name
        if present:
            path.write_bytes(payload)
        if canned is not None:
            path.with_name(name + ".out").write_text(
                canned if isinstance(canned, str) else json.dumps(canned, ensure_ascii=False),
                encoding="utf-8")
        self.records.append(dict(
            document_id=document_id, topic_slug=document_id.rsplit("-", 1)[0],
            title=document_id, source_type=source_type,
            source_url="https://example.invalid/post", source_attachment_name=name,
            published_at=None, target_academic_year=None,
            local_path=f"raw/{name}",
            sha256=sha256 or hashlib.sha256(payload).hexdigest(),
            size_bytes=len(payload), supersedes=None))
        return self

    def write(self):
        (self.root / "manifest.jsonl").write_text(
            "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in self.records),
            encoding="utf-8")
        return self.root


class ParserTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.directory, ignore_errors=True)
        self.out_dir = Path(self.directory) / "out"
        self.pdftotext = executable(self.directory, "pdftotext", FAKE_PDFTOTEXT)
        self.hwp_python = executable(self.directory, "hwp-python", FAKE_HWP_PYTHON)

    def parse(self, corpus, *, pdftotext=None, repeat=2):
        """Parse a fixture corpus, bypassing the frozen tool-version assertion."""
        documents = []
        for record in p0_parser.corpus_tools.load_manifest(corpus):
            record.pop("_line", None)
            documents.append(p0_parser.parse_document(
                record, corpus, pdftotext=pdftotext or self.pdftotext,
                hwp_python=self.hwp_python, text_dir=self.out_dir / "text",
                text_relative="out/text", repeat=repeat))
        return {d["document_id"]: d for d in documents}

    def only(self, corpus, **kwargs):
        documents = self.parse(corpus, **kwargs)
        self.assertEqual(len(documents), 1)
        return next(iter(documents.values()))

    def test_pdf_parses_and_reports_the_page_boundaries_the_tool_delimits(self):
        corpus = CorpusFixture(self.directory).add(
            "calendar-2026", "PDF", canned="first page\fsecond page\f").write()
        document = self.only(corpus)
        self.assertEqual(document["parse_status"], "SUCCESS")
        self.assertIsNone(document["failure"])
        text = (self.out_dir / "text/calendar-2026.txt").read_text(encoding="utf-8")
        self.assertEqual(text, "first page\fsecond page\f")
        self.assertEqual(document["text"]["sha256"],
                         hashlib.sha256(text.encode("utf-8")).hexdigest())
        self.assertEqual(document["page_count"], 2)
        self.assertEqual(document["page_boundaries"], [
            dict(page=1, char_start=0, char_end=10),
            dict(page=2, char_start=11, char_end=22)])
        self.assertEqual(text[0:10], "first page")
        self.assertEqual(text[11:22], "second page")

    def test_pdf_text_after_the_last_form_feed_is_still_a_page(self):
        corpus = CorpusFixture(self.directory).add(
            "calendar-2026", "PDF", canned="one\ftrailing").write()
        document = self.only(corpus)
        self.assertEqual(document["page_count"], 2)
        self.assertEqual(document["page_boundaries"][-1],
                         dict(page=2, char_start=4, char_end=12))

    def test_hwp_parses_paratext_in_record_order_with_section_boundaries(self):
        section0 = [
            {"type": "Paragraph", "content": {}},
            {"type": "ParaText", "content": {"chunks": [
                [[0, 3], "가 정"], [[3, 4], {"code": 13}], [[4, 7], " 통신문"]]}},
            {"type": "TableCell", "content": {}},
            {"type": "ParaText", "content": {"chunks": [[[0, 4], "수강료"]]}}]
        section1 = [{"type": "ParaText", "content": {"chunks": [[[0, 2], "붙임"]]}}]
        corpus = CorpusFixture(self.directory).add("notice-2026", "HWP", canned={
            "streams": ["BodyText/Section0", "BodyText/Section1"],
            "BodyText/Section0": section0, "BodyText/Section1": section1}).write()
        document = self.only(corpus)
        self.assertEqual(document["parse_status"], "SUCCESS")
        text = (self.out_dir / "text/notice-2026.txt").read_text(encoding="utf-8")
        self.assertEqual(text, "가 정 통신문\n수강료\n붙임")
        self.assertEqual(document["section_count"], 2)
        self.assertEqual(document["section_boundaries"], [
            dict(section=0, stream="BodyText/Section0", char_start=0, char_end=11,
                 paragraph_count=2),
            dict(section=1, stream="BodyText/Section1", char_start=12, char_end=14,
                 paragraph_count=1)])
        self.assertEqual(text[0:11], "가 정 통신문\n수강료")
        self.assertEqual(text[12:14], "붙임")

    def test_hwp_never_reports_a_physical_page(self):
        corpus = CorpusFixture(self.directory).add("notice-2026", "HWP", canned={
            "streams": ["BodyText/Section0"],
            "BodyText/Section0": [{"type": "ParaText",
                                   "content": {"chunks": [[[0, 2], "본문"]]}}]}).write()
        document = self.only(corpus)
        self.assertIsNone(document["page_boundaries"])
        self.assertIsNone(document["page_count"])
        report = self.report([document])
        p0_parser.validate(report)
        for invented in (dict(page_count=1),
                         dict(page_boundaries=[dict(page=1, char_start=0, char_end=2)])):
            with self.subTest(invented=sorted(invented)):
                forged = self.report([{**document, **invented}])
                with self.assertRaises(p0_parser.ParserError) as caught:
                    p0_parser.validate(forged)
                self.assertIn("physical page", str(caught.exception))

    def test_unsupported_source_type_fails_without_output(self):
        corpus = CorpusFixture(self.directory).add("notice-2026", "HWPX").write()
        document = self.only(corpus)
        self.assertEqual(document["parse_status"], "FAILED")
        self.assertEqual(document["failure"]["code"], "UNSUPPORTED_SOURCE_TYPE")
        self.assertIsNone(document["text"])
        self.assertFalse((self.out_dir / "text").exists())

    def test_missing_source_fails(self):
        corpus = CorpusFixture(self.directory).add(
            "calendar-2026", "PDF", canned="page\f", present=False).write()
        document = self.only(corpus)
        self.assertEqual(document["failure"]["code"], "SOURCE_MISSING")

    def test_source_that_no_longer_matches_the_manifest_bytes_fails(self):
        corpus = CorpusFixture(self.directory).add(
            "calendar-2026", "PDF", canned="page\f", sha256="0" * 64).write()
        document = self.only(corpus)
        self.assertEqual(document["failure"]["code"], "SOURCE_INTEGRITY_MISMATCH")

    def test_empty_output_fails(self):
        corpus = CorpusFixture(self.directory).add(
            "calendar-2026", "PDF", canned=" \n\f\n ").write()
        document = self.only(corpus)
        self.assertEqual(document["failure"]["code"], "EMPTY_OUTPUT")
        self.assertIsNone(document["text"])
        self.assertFalse((self.out_dir / "text").exists())

    def test_parser_execution_failure_is_recorded_as_a_status(self):
        corpus = CorpusFixture(self.directory).add("calendar-2026", "PDF").write()
        failing = executable(self.directory, "failing-pdftotext", FAILING_PDFTOTEXT)
        document = self.only(corpus, pdftotext=failing)
        self.assertEqual(document["failure"]["code"], "PARSER_EXECUTION_FAILED")
        self.assertIn("Permission Error", document["failure"]["detail"])

    def test_repeated_extraction_must_agree(self):
        corpus = CorpusFixture(self.directory).add(
            "calendar-2026", "PDF", canned="stable page\f").write()
        self.assertIs(self.only(corpus)["repeat_identical"], True)
        unstable = executable(self.directory, "unstable-pdftotext", UNSTABLE_PDFTOTEXT)
        document = self.only(corpus, pdftotext=unstable)
        self.assertEqual(document["failure"]["code"], "NON_DETERMINISTIC_OUTPUT")
        self.assertIsNone(document["text"])

    def test_a_single_extraction_cannot_claim_determinism(self):
        corpus = CorpusFixture(self.directory).add(
            "calendar-2026", "PDF", canned="page\f").write()
        with self.assertRaises(p0_parser.ParserError):
            p0_parser.parse_corpus(corpus, pdftotext=self.pdftotext,
                                   hwp_python=self.hwp_python, out_dir=self.out_dir,
                                   repeat=1)

    def test_manifest_identity_is_preserved_and_failures_are_isolated(self):
        corpus = (CorpusFixture(self.directory)
                  .add("calendar-2026", "PDF", canned="page one\f")
                  .add("notice-2026", "HWPX")
                  .add("guide-2027", "PDF", canned="page two\f", present=False)
                  .write())
        documents = self.parse(corpus)
        self.assertEqual(sorted(documents), ["calendar-2026", "guide-2027", "notice-2026"])
        manifest = {json.loads(line)["document_id"]: json.loads(line)
                    for line in (corpus / "manifest.jsonl").read_text(encoding="utf-8").splitlines()}
        for document_id, document in documents.items():
            record = manifest[document_id]
            self.assertEqual(document["source_type"], record["source_type"])
            self.assertEqual(document["source"], dict(
                local_path=record["local_path"], sha256=record["sha256"],
                size_bytes=record["size_bytes"]))
        self.assertEqual(documents["calendar-2026"]["parse_status"], "SUCCESS")
        self.assertEqual(documents["notice-2026"]["failure"]["code"], "UNSUPPORTED_SOURCE_TYPE")
        self.assertEqual(documents["guide-2027"]["failure"]["code"], "SOURCE_MISSING")

    def report(self, documents):
        success = [d for d in documents if d["parse_status"] == "SUCCESS"]
        config = p0_parser.parser_config(p0_parser.PDFTOTEXT_VERSION, p0_parser.PYHWP_VERSION)
        return dict(
            schema_version="1",
            control=dict(control_id="P0", implementation=p0_parser.IMPLEMENTATION,
                         version=p0_parser.IMPLEMENTATION_VERSION, config=config,
                         config_sha256=hashlib.sha256(
                             p0_parser.canonical_bytes(config)).hexdigest()),
            source_corpus=dict(corpus_version="fixture-v0", path="fixture/manifest.jsonl",
                               sha256="0" * 64),
            text_output_dir="out/text", documents=documents,
            summary=dict(document_count=len(documents), success_count=len(success),
                         failed_count=len(documents) - len(success),
                         deterministic=all(d["repeat_identical"] is True for d in success)))

    def test_validate_rejects_output_attached_to_a_failure(self):
        corpus = CorpusFixture(self.directory).add("notice-2026", "HWPX").write()
        failed = self.only(corpus)
        forged = {**failed, "text": dict(path="out/text/notice-2026.txt", sha256="0" * 64,
                                         bytes=4, characters=4)}
        with self.assertRaises(p0_parser.ParserError):
            p0_parser.validate(self.report([forged]))

    def test_validate_rejects_a_summary_that_disagrees_with_the_documents(self):
        corpus = CorpusFixture(self.directory).add(
            "calendar-2026", "PDF", canned="page\f").write()
        report = self.report([self.only(corpus)])
        report["summary"]["failed_count"] = 1
        with self.assertRaises(p0_parser.ParserError):
            p0_parser.validate(report)

    def test_frozen_configuration_identity_is_stable(self):
        config = p0_parser.parser_config(p0_parser.PDFTOTEXT_VERSION, p0_parser.PYHWP_VERSION)
        self.assertEqual(
            hashlib.sha256(p0_parser.canonical_bytes(config)).hexdigest(),
            "2a749ebc44f8f05b2707dde33579c353d1070d925ba8d35ee187dc2b16243b30")

    def test_section_enumeration_uses_existing_numeric_indices(self):
        corpus = CorpusFixture(self.directory).add("notice-2026", "HWP", canned={
            "streams": ["BodyText/Section10", "BodyText/Section0", "BodyText/Section2"]}).write()
        self.assertEqual(p0_parser.hwp_sections(corpus / "raw/notice-2026.bin", self.hwp_python),
                         [0, 2, 10])

    def test_validator_rejects_missing_enumeration_and_incorrect_config_hash(self):
        report = self.report([])
        del report["control"]["config"]["HWP"]["section_enumeration"]
        report["control"]["config_sha256"] = hashlib.sha256(
            p0_parser.canonical_bytes(report["control"]["config"])).hexdigest()
        with self.assertRaises(p0_parser.ParserError):
            p0_parser.validate(report)
        report = self.report([])
        report["control"]["config_sha256"] = "0" * 64
        with self.assertRaises(p0_parser.ParserError):
            p0_parser.validate(report)


def frozen_tools_available():
    try:
        p0_parser.tool_versions("pdftotext", sys.executable)
    except p0_parser.ParserError:
        return False
    return True


@unittest.skipUnless((CORPUS / "manifest.jsonl").is_file() and (CORPUS / "raw").is_dir(),
                     "pilot corpus package is not present locally")
@unittest.skipUnless(frozen_tools_available(),
                     "frozen Poppler/pyhwp tools are unavailable; see requirements-p0.lock")
class CorpusIntegrationTest(unittest.TestCase):
    """Parse the real pilot corpus with the frozen tools."""

    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.mkdtemp()
        cls.out_dir = Path(cls.directory) / "out"
        cls.report = p0_parser.parse_corpus(
            CORPUS, pdftotext="pdftotext", hwp_python=sys.executable,
            out_dir=cls.out_dir, repeat=2)
        cls.documents = {d["document_id"]: d for d in cls.report["documents"]}

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.directory, ignore_errors=True)

    def test_every_manifest_document_is_attempted_exactly_once(self):
        manifest = [json.loads(line)["document_id"] for line
                    in (CORPUS / "manifest.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual([d["document_id"] for d in self.report["documents"]], manifest)
        self.assertEqual(self.report["summary"]["document_count"], len(manifest))

    def test_all_seven_documents_parse_deterministically(self):
        self.assertEqual(self.report["summary"]["success_count"], 7)
        self.assertEqual(self.report["summary"]["failed_count"], 0)
        self.assertTrue(self.report["summary"]["deterministic"])

    def test_text_artifacts_match_their_recorded_hashes(self):
        for document in self.report["documents"]:
            payload = (p0_parser.ROOT / document["text"]["path"]).read_bytes()
            self.assertEqual(hashlib.sha256(payload).hexdigest(), document["text"]["sha256"])
            self.assertEqual(len(payload), document["text"]["bytes"])
            self.assertTrue(payload.strip())

    def test_pdf_page_counts_come_from_the_documents_themselves(self):
        self.assertEqual(
            {i: d["page_count"] for i, d in self.documents.items() if d["source_type"] == "PDF"},
            {"academic-calendar-2026-0223": 2, "academic-calendar-2026-0312": 2,
             "academic-calendar-2026-0409": 2, "academic-calendar-2026-0618": 2,
             "curriculum-plan-2026": 3, "admission-guide-2027": 23})

    def test_hwp_reports_its_section_and_no_page(self):
        document = self.documents["afterschool-fee-2026-s1"]
        self.assertIsNone(document["page_count"])
        self.assertIsNone(document["page_boundaries"])
        self.assertEqual([s["stream"] for s in document["section_boundaries"]],
                         ["BodyText/Section0"])

    def test_a_second_run_reproduces_the_same_bytes(self):
        again = p0_parser.parse_corpus(
            CORPUS, pdftotext="pdftotext", hwp_python=sys.executable,
            out_dir=Path(self.directory) / "again", repeat=2)
        self.assertEqual(
            [(d["document_id"], d["text"]["sha256"]) for d in again["documents"]],
            [(d["document_id"], d["text"]["sha256"]) for d in self.report["documents"]])
        def without_output_location(documents):
            return [{**d, "text": {**d["text"], "path": None}} for d in documents]
        self.assertEqual(
            p0_parser.canonical_bytes(without_output_location(again["documents"])),
            p0_parser.canonical_bytes(without_output_location(self.report["documents"])))

    def test_report_supplies_the_status_document_eligibility_is_computed_from(self):
        # retrieval-benchmark-plan §4.1 derives eligibility from this status; the
        # decision itself stays with the run-level owner and is not stored here.
        self.assertEqual({d["document_id"] for d in self.report["documents"]
                          if d["parse_status"] == "SUCCESS"}, set(self.documents))
        self.assertNotIn("benchmark_eligible", p0_parser.DOCUMENT["properties"])
        self.assertNotIn("parse_status", json.loads(
            (CORPUS / "manifest.jsonl").read_text(encoding="utf-8").splitlines()[0]))


@unittest.skipUnless((CORPUS / "raw").is_dir() and frozen_tools_available(),
                     "pilot corpus or frozen tools unavailable")
class GoldenDiagnosticTest(unittest.TestCase):
    def test_published_golden_quotes_are_found_in_p0_output(self):
        """Diagnostic comparison only; parser output is never fitted to a quote."""
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        p0_parser.parse_corpus(CORPUS, pdftotext="pdftotext", hwp_python=sys.executable,
                               out_dir=Path(directory), repeat=2)
        completed = subprocess.run(
            [sys.executable, "-m", "scripts.golden_tools",
             "--dataset", "evaluation/datasets/golden-v1.jsonl",
             "--corpus", str(CORPUS), "--source-text-dir", str(Path(directory) / "text")],
            cwd=p0_parser.ROOT, capture_output=True, check=False)
        self.assertEqual(completed.returncode, 0, completed.stderr.decode("utf-8", "replace"))
        checks = [check for item in json.loads(completed.stdout)["items"]
                  for check in item["locator_checks"]]
        self.assertEqual(sum(c["source_check"] == "TEXT_MATCH" for c in checks), 6)
        self.assertEqual(sum(c["source_check"] == "WARNING_NO_TEXT_MATCH" for c in checks), 0)


if __name__ == "__main__":
    unittest.main()
