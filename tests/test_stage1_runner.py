"""Fake adapter only. Never load real weights or run candidate screening."""
import hashlib
import contextlib
import io
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import numpy as np
from scripts import stage1_runner as runner, stage1_results as results
from scripts.stage1_candidates import CANDIDATES
from scripts.stage1_embeddings import EmbeddingHealthError, RuntimeUnavailable
from scripts.stage1_screening import load_inputs, main


class ObservationTest(unittest.TestCase):
    def test_cli_dispatches_candidate_and_status_without_model_loading(self):
        for status, code in (('PASS', 0), ('FAIL', 1), ('BLOCKED', 2)):
            with patch.object(runner, 'run', return_value=({'status': status}, 'a'*64)) as run, \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(['--candidate', 'bge-m3', '--device', 'cuda',
                                       '--result-path', 'evaluation/results/test.json']), code)
            self.assertEqual(run.call_args.args[0], CANDIDATES['bge-m3'])
            self.assertEqual(run.call_args.kwargs['device'], 'cuda')

    def test_success_and_units(self):
        cuda = Mock()
        cuda.is_available.return_value = True
        cuda.get_device_name.return_value = 'Fake GPU'
        cuda.max_memory_allocated.return_value = 1234
        obs = runner.Observations('cuda', clock=iter([10., 12.]).__next__, rss=lambda: 3456, cuda=cuda)
        obs.successful_calls = 8
        values = {o['name']: o for o in obs.finalize()}
        self.assertEqual(obs.accelerator, 'Fake GPU')
        cuda.reset_peak_memory_stats.assert_called_once()
        for name, expected in dict(successful_calls=8, retry_count=0, wall_time=2., throughput=4.,
                                   peak_ram=3456, peak_vram=1234).items():
            self.assertEqual(values[name]['value'], expected)
            self.assertEqual(values[name]['unit'], results.OBSERVATIONS[name])

    def test_unavailable_does_not_fail_candidate(self):
        for device in ('cpu', 'cuda'):
            cuda = Mock()
            cuda.is_available.return_value = False
            obs = runner.Observations(device, clock=iter([1., 1.]).__next__,
                                      rss=Mock(side_effect=OSError()), cuda=cuda)
            values = {o['name']: o for o in obs.finalize()}
            for name in ('peak_ram', 'peak_vram', 'throughput'):
                self.assertIsNone(values[name]['value'])
                self.assertTrue(values[name]['reason'])
            self.assertIsNone(obs.accelerator)
            cuda.reset_peak_memory_stats.assert_not_called()

    def test_linux_peak_rss_conversion(self):
        with patch('resource.getrusage', return_value=SimpleNamespace(ru_maxrss=123)), patch.object(runner.sys, 'platform', 'linux'):
            self.assertEqual(runner.peak_rss(), 123 * 1024)


class RunnerTest(unittest.TestCase):
    def setUp(self):
        self.inputs = load_inputs()
        self.candidate = CANDIDATES['bge-m3']
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        # Copy only referenced inputs/config files, never raw source corpus.
        for relative in ('requirements-stage1.lock', 'docs/evaluation/retrieval-benchmark-plan.md',
                         'evaluation/datasets/stage1-golden-v1.json'):
            dest = self.root / relative
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes((results.sample.ROOT / relative).read_bytes())
        self.patches = [patch.object(results.sample, 'ROOT', self.root),
                        patch.object(results.sample, 'ARTIFACT', self.root / 'evaluation/datasets/stage1-golden-v1.json'),
                        patch.object(results.sample, 'GOLDEN', self.root / 'evaluation/datasets/golden-v1.jsonl'),
                        patch.object(results.sample, 'CORPUS', self.root / 'evaluation/corpus/pilot-v0.1')]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)

    def metadata(self, accelerator):
        return (dict(os='fake', architecture='x86_64', python='3.10.12', cpu='fake',
                     accelerator=accelerator, available_memory_bytes=100,
                     dependency_lock=runner.reference('requirements-stage1.lock')),
                dict(source_revision='a'*40, working_tree_dirty=False, dirty_patch=None,
                     benchmark_plan=runner.reference('docs/evaluation/retrieval-benchmark-plan.md'),
                     observed_at='fixture'))

    def adapter(self, failure=None):
        vectors = np.eye(3, self.candidate.dimension, dtype=np.float32)
        queries = {q.text: vectors[i] for i, q in enumerate(self.inputs.queries)}
        docs = {p.quote: vectors[i] for i, p in enumerate(self.inputs.passages)}
        def query(text):
            if failure:
                raise failure
            return queries[text]
        return SimpleNamespace(candidate=self.candidate, embed_query=query, embed_document=lambda t: docs[t])

    def run_fake(self, *, failure=None, loader=None):
        return runner.run(self.candidate, 'evaluation/results/fixture.json',
                          loader=loader or Mock(return_value=self.adapter(failure)),
                          input_loader=lambda: self.inputs, metadata_factory=self.metadata,
                          observation_factory=lambda device: runner.Observations(device,
                              clock=iter([0., 2.]).__next__, rss=lambda: 1024))

    def test_pass_mapping_and_written_sha(self):
        value, digest = self.run_fake()
        self.assertEqual(value['status'], 'PASS')
        observations = {o['name']: o['value'] for o in value['operational_observations']}
        self.assertEqual(observations['successful_calls'], 7)
        self.assertEqual(observations['retry_count'], 0)
        self.assertEqual(observations['throughput'], 3.5)
        self.assertEqual(value['candidate']['model_id'], self.candidate.model)
        path = self.root / 'evaluation/results/fixture.json'
        self.assertEqual(digest, hashlib.sha256(path.read_bytes()).hexdigest())
        self.assertEqual(results.read_result(path, inputs=self.inputs), value)
        self.assertEqual(list(path.parent.iterdir()), [path])

    def test_fail_saved(self):
        value, _ = self.run_fake(failure=EmbeddingHealthError('zero vector'))
        self.assertEqual(value['status'], 'FAIL')
        self.assertTrue((self.root / 'evaluation/results/fixture.json').exists())

    def test_runtime_blocked_saved_no_retry(self):
        loader = Mock(side_effect=RuntimeUnavailable('CUDA unavailable'))
        value, _ = self.run_fake(loader=loader)
        self.assertEqual(value['status'], 'BLOCKED')
        loader.assert_called_once()
        self.assertEqual(next(o['value'] for o in value['operational_observations'] if o['name']=='successful_calls'), 0)

    def test_inference_oom_blocked(self):
        value, _ = self.run_fake(failure=RuntimeError('CUDA out of memory'))
        self.assertEqual(value['status'], 'BLOCKED')

    def test_resource_unavailable_still_passes_and_accelerator_maps(self):
        cuda = Mock()
        cuda.is_available.return_value = True
        cuda.get_device_name.return_value = 'Fake GPU'
        cuda.max_memory_allocated.side_effect = RuntimeError('measurement unavailable')
        value, _ = runner.run(self.candidate, 'evaluation/results/fixture.json', device='cuda',
            loader=Mock(return_value=self.adapter()), input_loader=lambda: self.inputs,
            metadata_factory=self.metadata, observation_factory=lambda device: runner.Observations(
                device, clock=iter([0., 2.]).__next__, rss=Mock(side_effect=OSError()), cuda=cuda))
        self.assertEqual(value['status'], 'PASS')
        self.assertEqual(value['environment']['accelerator'], 'Fake GPU')
        for row in value['operational_observations']:
            if row['name'] in ('peak_ram', 'peak_vram'):
                self.assertIsNone(row['value'])
                self.assertTrue(row['reason'])

    def test_invalid_input_never_publishes(self):
        with self.assertRaises(ValueError):
            runner.run(self.candidate, 'evaluation/results/fixture.json',
                loader=Mock(return_value=self.adapter()), input_loader=Mock(side_effect=ValueError('invalid sample')),
                metadata_factory=self.metadata)
        self.assertFalse((self.root / 'evaluation/results/fixture.json').exists())

    def test_validation_and_serializer_failure_never_publish(self):
        for function in ('validate', 'serialize'):
            with patch.object(results, function, side_effect=ValueError('invalid')):
                with self.assertRaises(ValueError):
                    self.run_fake()
            self.assertFalse((self.root / 'evaluation/results/fixture.json').exists())

    def test_atomic_publication_failure_removes_temporary_file(self):
        with patch.object(results.os, 'link', side_effect=OSError('write failure')):
            with self.assertRaises(OSError):
                self.run_fake()
        self.assertEqual(list((self.root / 'evaluation/results').iterdir()), [])

    def test_invalid_path_does_not_load(self):
        loader = Mock()
        with self.assertRaises(ValueError):
            runner.run(self.candidate, 'outside.json', loader=loader)
        loader.assert_not_called()


if __name__ == '__main__':
    unittest.main()
