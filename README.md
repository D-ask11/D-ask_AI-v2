# D-ask_AI-v2

## Pilot corpus

Raw pilot sources are not stored in Git. Restore and verify the exact registered bytes:

```bash
python3 scripts/corpus_tools.py fetch --corpus evaluation/corpus/pilot-v0.1
```

Validate an existing local corpus without network access:

```bash
python3 scripts/corpus_tools.py validate --corpus evaluation/corpus/pilot-v0.1
```

The manifest pins the official attachment name, byte size, and SHA-256. Fetching
fails closed for missing, ambiguous, or changed attachments. An existing invalid
file is replaced only when `--force` is explicitly supplied.
