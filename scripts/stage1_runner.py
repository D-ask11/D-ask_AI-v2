"""Single-candidate Stage 1 execution; offline snapshots only, no retries."""
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import platform
import subprocess
import sys
import time

from scripts import stage1_results as results
from scripts.stage1_embeddings import EmbeddingAdapter, RuntimeUnavailable
from scripts.stage1_screening import load_inputs, screen_in_memory, ScreeningComputation


def peak_rss():
    import resource
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == 'linux':
        return int(value * 1024)
    if sys.platform == 'darwin':
        return int(value)
    raise RuntimeError('unsupported RSS unit')


class Observations:
    def __init__(self, device, *, clock=time.perf_counter, rss=peak_rss, cuda=None):
        self.clock, self.rss, self.device = clock, rss, device
        self.start = clock()
        self.successful_calls = 0
        self.cuda = cuda
        self.accelerator = None
        self.vram_reason = 'CPU execution'
        if device == 'cuda':
            try:
                if self.cuda is None:
                    import torch
                    self.cuda = torch.cuda
                if not self.cuda.is_available():
                    raise RuntimeUnavailable('CUDA unavailable')
                self.accelerator = self.cuda.get_device_name()
                self.cuda.reset_peak_memory_stats()
                self.vram_reason = None
            except Exception:
                self.vram_reason = 'CUDA peak observation unavailable'

    def finalize(self):
        ram, ram_reason = None, None
        try:
            ram = self.rss()
        except Exception:
            ram_reason = 'process peak RSS unavailable'
        vram, vram_reason = None, self.vram_reason
        if vram_reason is None:
            try:
                vram = int(self.cuda.max_memory_allocated())
            except Exception:
                vram_reason = 'CUDA peak observation unavailable'
        elapsed = self.clock() - self.start
        if elapsed < 0:
            raise ValueError('monotonic clock moved backwards')
        values = dict(successful_calls=(self.successful_calls, None), retry_count=(0, None),
                      wall_time=(elapsed, None),
                      throughput=(self.successful_calls / elapsed, None) if elapsed > 0
                      else (None, 'zero elapsed time'),
                      peak_ram=(ram, ram_reason), peak_vram=(vram, vram_reason))
        return [dict(name=n, unit=results.OBSERVATIONS[n], value=v, reason=r)
                for n, (v, r) in sorted(values.items())]


class CountedAdapter:
    def __init__(self, adapter, observations):
        self.adapter, self.observations = adapter, observations
        self.candidate = adapter.candidate

    def call(self, method, text):
        value = method(text)
        self.observations.successful_calls += 1
        return value

    def embed_query(self, text):
        return self.call(self.adapter.embed_query, text)

    def embed_document(self, text):
        return self.call(self.adapter.embed_document, text)


def reference(path):
    path = Path(path)
    resolved = (results.sample.ROOT / path).resolve()
    if path.is_absolute() or '..' in path.parts or not resolved.is_relative_to(results.sample.ROOT):
        raise ValueError('reference must remain inside repository')
    return dict(path=path.as_posix(), sha256=hashlib.sha256(resolved.read_bytes()).hexdigest())


def metadata(accelerator, *, dirty_patch=None):
    def git(*args):
        return subprocess.check_output(['git', *args], cwd=results.sample.ROOT).decode().strip()
    dirty = bool(git('status', '--porcelain'))
    if dirty and dirty_patch is None:
        raise ValueError('dirty source requires --dirty-patch covering tracked/untracked changes (Run Manifest §9.1)')
    environment = dict(os=platform.platform(), architecture=platform.machine(), python=platform.python_version(),
                       dependency_lock=reference('requirements-stage1.lock'),
                       cpu=platform.processor() or platform.machine(), accelerator=accelerator,
                       available_memory_bytes=os.sysconf('SC_AVPHYS_PAGES') * os.sysconf('SC_PAGE_SIZE'))
    provenance = dict(source_revision=git('rev-parse', 'HEAD'), working_tree_dirty=dirty,
                      dirty_patch=reference(dirty_patch) if dirty else None,
                      benchmark_plan=reference('docs/evaluation/retrieval-benchmark-plan.md'),
                      observed_at=datetime.now(timezone.utc).isoformat())
    return environment, provenance


def run(candidate, path, *, device='cpu', cache_dir=None, loader=None,
        input_loader=load_inputs, observation_factory=Observations, metadata_factory=metadata):
    candidate.validate()
    if device not in ('cpu', 'cuda'):
        raise ValueError('unsupported device')
    # Validate path before any costly work, retaining the existing path convention.
    results.result_destination(path)
    observations = observation_factory(device)
    environment, provenance = metadata_factory(observations.accelerator)
    loader = loader or EmbeddingAdapter.from_cache
    load_error = None
    try:
        adapter = loader(candidate, device=device, cache_dir=cache_dir)
    except (RuntimeError, OSError, ImportError, ValueError, MemoryError) as exc:
        # Loading cannot supply health evidence. Never turn this into candidate FAIL.
        load_error = type(exc).__name__
    inputs = input_loader()  # Invalid canonical inputs abort, without a result artifact.
    if load_error:
        computation = ScreeningComputation('BLOCKED', 'model loading unavailable: ' + load_error)
    else:
        try:
            computation = screen_in_memory(inputs, CountedAdapter(adapter, observations))
        except (RuntimeError, OSError, ImportError, MemoryError) as exc:
            computation = ScreeningComputation('BLOCKED', 'runtime unavailable: ' + type(exc).__name__)
    operational = observations.finalize()
    result = results.build_result(inputs, candidate, computation,
        environment=environment, provenance=provenance, operational_observations=operational,
        external_observation=dict(records=[], reason='No verified exact-revision public result supplied'))
    digest = results.write_result(path, result, inputs=inputs)
    return result, digest
