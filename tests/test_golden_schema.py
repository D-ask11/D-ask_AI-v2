import copy
import json
import subprocess
import sys
import unittest
from pathlib import Path

from scripts.golden_tools import inspect_dataset, load_items, validate_structure

ROOT = Path(__file__).resolve().parents[1]


class GoldenSchemaTest(unittest.TestCase):
    def setUp(self):
        self.base = json.loads((ROOT / 'tests/fixtures/golden/semantic-valid.json').read_text())

    def test_all_candidates(self):
        for item in load_items(ROOT / 'evaluation/datasets/golden-v1.candidates.jsonl'):
            with self.subTest(id=item['id']):
                self.assertEqual(validate_structure(item), [])

    def test_required_and_primitive_fields(self):
        for field in ('id', 'query', 'question_type', 'query_temporal_resolution',
                      'evidence_groups', 'reference_answer', 'required_facts', 'forbidden_claims'):
            item = copy.deepcopy(self.base)
            del item[field]
            with self.subTest(missing=field):
                self.assertTrue(validate_structure(item))
        for field, value in [('query', 3), ('query_temporal_resolution', 0),
                             ('question_type', 'OTHER'), ('required_facts', [False]),
                             ('query', ' \t\n'), ('query', '\u3000')]:
            item = copy.deepcopy(self.base)
            item[field] = value
            with self.subTest(field=field, value=value):
                self.assertTrue(validate_structure(item))

    def test_nested_shape_and_unknown_fields(self):
        for path in [[], ['evidence_groups', 0], ['evidence_groups', 0, 'items', 0],
                     ['partial_evidence_items', 0], ['hard_negatives', 0]]:
            item = copy.deepcopy(self.base)
            target = item
            for key in path:
                target = target[key]
            target['unexpected'] = 'drift'
            with self.subTest(path=path):
                self.assertTrue(validate_structure(item))
        for groups in [None, {}, [None], [{}], [{'items': []}], [{'items': [None]}]]:
            item = copy.deepcopy(self.base)
            item['evidence_groups'] = groups
            self.assertTrue(validate_structure(item))
            report = inspect_dataset([item], {})
            self.assertEqual(report['items'][0]['semantic_validation'], 'NOT_RUN')
            self.assertEqual(report['semantic_error_count'], 0)

    def test_evidence_types_and_locators(self):
        for field, values in {'page': [0, -1, True, 1.5, 'iii', '3-4', None],
                              'evidence_form': ['IMAGE', False, None],
                              'quote': ['', '   ', None]}.items():
            for value in values:
                item = copy.deepcopy(self.base)
                item['evidence_groups'][0]['items'][0][field] = value
                with self.subTest(field=field, value=value):
                    self.assertTrue(validate_structure(item))
        for form, required in [('PROSE', 'quote'), ('LIST', 'quote'), ('TABLE', 'semantic_note')]:
            item = copy.deepcopy(self.base)
            item['evidence_groups'] = [{'items': [{'document_id': 'a', 'evidence_form': form}]}]
            self.assertTrue(validate_structure(item))
            item['evidence_groups'][0]['items'][0][required] = 'locator'
            self.assertEqual(validate_structure(item), [])
            item['partial_evidence_items'] = [{'document_id': 'd', 'evidence_form': form}]
            self.assertEqual(validate_structure(item), [])

    def test_negative_boolean_and_semantic_condition_ownership(self):
        for value in [0, 1, 'false', None, []]:
            item = copy.deepcopy(self.base)
            item['hard_negatives'][0]['temporal_conflict'] = value
            self.assertTrue(validate_structure(item))
        item = copy.deepcopy(self.base)
        del item['hard_negatives'][0]['scope_mismatch_note']
        self.assertEqual(validate_structure(item), [])
        docs = {k: {} for k in 'abcde'}
        report = inspect_dataset([item], docs)
        self.assertEqual(report['schema_error_count'], 0)
        self.assertIn('V6-B', {e['rule'] for e in report['items'][0]['errors']})

    def test_null_for_every_present_field(self):
        paths = []
        def walk(value, path):
            if isinstance(value, dict):
                for key, child in value.items():
                    paths.append(path + [key])
                    walk(child, path + [key])
            elif isinstance(value, list):
                for i, child in enumerate(value):
                    paths.append(path + [i])
                    walk(child, path + [i])
        walk(self.base, [])
        for path in paths:
            item = copy.deepcopy(self.base)
            target = item
            for key in path[:-1]:
                target = target[key]
            target[path[-1]] = None
            with self.subTest(path=path):
                self.assertTrue(validate_structure(item))

    def test_empty_arrays_and_optional_omission(self):
        item = copy.deepcopy(self.base)
        for field in ('evidence_groups', 'required_facts', 'forbidden_claims',
                      'diagnostic_tags', 'partial_evidence_items', 'hard_negatives'):
            item[field] = []
        self.assertEqual(validate_structure(item), [])
        for field in ('diagnostic_tags', 'partial_evidence_items', 'hard_negatives'):
            del item[field]
        self.assertEqual(validate_structure(item), [])

    def test_cli_pass_is_unpublished_and_schema_errors_fail(self):
        import tempfile
        command = [sys.executable, str(ROOT / 'scripts/golden_tools.py'),
                   '--corpus', str(ROOT / 'evaluation/corpus/pilot-v0.1'), '--dataset']
        result = subprocess.run(command + [str(ROOT / 'evaluation/datasets/golden-v1.candidates.jsonl')],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 2, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['status'], 'PENDING_CANONICAL_PUBLICATION')
        self.assertFalse(report['canonical_valid'])
        self.assertEqual(report['schema_validation'], 'PASS')
        self.assertEqual(report['semantic_validation'], 'PASS')
        canonical = ROOT / 'evaluation/datasets/golden-v1.jsonl'
        result = subprocess.run(command + [str(canonical)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['status'], 'CANONICAL_VALID')
        self.assertTrue(report['canonical_valid'])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'invalid.jsonl'
            path.write_text('{"query": null}\n')
            result = subprocess.run(command + [str(path)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertGreater(json.loads(result.stdout)['schema_error_count'], 0)

    def test_integral_json_page_matches_schema_and_source_check(self):
        item = copy.deepcopy(self.base)
        item['evidence_groups'][0]['items'][0]['page'] = 2.0
        report = inspect_dataset([item], {k: {} for k in 'abcde'},
                                 {'a': 'irrelevant\fEvidence A\f'})
        self.assertEqual(report['error_count'], 0)
        self.assertEqual(report['items'][0]['locator_checks'][0]['source_check'], 'TEXT_MATCH')
        self.assertEqual(item['evidence_groups'][0]['items'][0]['page'], 2.0)
