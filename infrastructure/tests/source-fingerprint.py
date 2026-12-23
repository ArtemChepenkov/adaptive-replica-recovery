#!/usr/bin/env python3
"""Bounded hash-only identity of selected workspace sources, including untracked files.

Build outputs, caches, documentation/assets and credential files are outside this
declared source scope. Authored src packages may use artifact-like directory names.
This selected scope is not a complete compiler input manifest. JAR/image hashes
are separate runtime evidence.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE_ROOTS = ('experiment-platform', 'infrastructure', 'analysis', 'cruise-control')
EXCLUDED_DIRECTORIES = frozenset(('.git', '.gradle', 'build', 'results', 'out', 'tmp',
    'node_modules', '__pycache__', 'docs', 'assets', '.venv', 'venv', 'secrets', '.secrets', 'credentials'))
AUTHORED_SRC_OVERRIDES = frozenset(('build', 'results', 'out', 'tmp', 'docs', 'assets'))
EXTENSIONS = frozenset(('.java', '.kt', '.scala', '.py', '.js', '.cjs', '.mjs', '.ts',
    '.json', '.yaml', '.yml', '.properties', '.xml', '.gradle', '.kts', '.sh', '.bash',
    '.html', '.css', '.svg', '.proto', '.toml', '.ini', '.cfg', '.conf', '.sql', '.ftl',
    '.mustache', '.csv', '.tsv', '.sha256', '.lock'))
SPECIAL_FILENAMES = frozenset(('dockerfile', 'gradlew', 'gradlew.bat', '.dockerignore'))
MAX_FILES = 30000
MAX_FILE_BYTES = 32 * 1024 * 1024
MAX_TOTAL_BYTES = 512 * 1024 * 1024


def _link(path):
    return path.is_symlink() or getattr(path, 'is_junction', lambda: False)()


def _allowed(path):
    name = path.name.lower()
    if name.startswith('.env') or name in ('credentials.json', 'secrets.json', 'service-account.json',
            'service_account.json') or name.endswith(('-credentials.json', '.credentials.json', '.secrets.json')):
        return False
    return name in SPECIAL_FILENAMES or name.startswith('dockerfile.') or path.suffix.lower() in EXTENSIONS


def _excluded_directory(path, root):
    name = path.name.lower()
    if name not in EXCLUDED_DIRECTORIES:
        return False
    inside_src = any(part.lower() == 'src' for part in path.relative_to(root).parts[:-1])
    return not (inside_src and name in AUTHORED_SRC_OVERRIDES)


def fingerprint(root=ROOT):
    root = Path(root).resolve()
    if not root.is_dir():
        raise ValueError('workspace source root must be a directory')
    hashes, total = {}, 0
    for selected in SOURCE_ROOTS:
        source = root/selected
        if not source.exists():
            continue
        if _link(source) or not source.is_dir() or root not in source.resolve().parents:
            raise ValueError('source directories must be regular directories inside the workspace')

        def walk_error(error):
            raise error

        for directory, directories, filenames in os.walk(source, followlinks=False, onerror=walk_error):
            base = Path(directory)
            kept = []
            for name in sorted(directories):
                path = base/name
                if _excluded_directory(path, root):
                    continue
                if _link(path) or root not in path.resolve().parents:
                    raise ValueError('source directory links are outside the reproducible source scope')
                kept.append(name)
            directories[:] = kept
            for name in sorted(filenames):
                file = base/name
                if not _allowed(file):
                    continue
                if _link(file) or not file.is_file() or root not in file.resolve().parents:
                    raise ValueError('source files must be regular files inside the workspace')
                before = file.stat()
                if len(hashes) >= MAX_FILES or before.st_size > MAX_FILE_BYTES or total + before.st_size > MAX_TOTAL_BYTES:
                    raise ValueError('source fingerprint size/count bound exceeded; sources were not truncated')
                digest = hashlib.sha256()
                with file.open('rb') as stream:
                    for block in iter(lambda: stream.read(1024 * 1024), b''):
                        digest.update(block)
                after = file.stat()
                if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
                    raise ValueError('source changed while fingerprinting')
                hashes[file.relative_to(root).as_posix()] = digest.hexdigest()
                total += before.st_size
    canonical = json.dumps(hashes, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    return {'schemaVersion': 1, 'scope': 'SELECTED_WORKSPACE_SOURCES_NOT_BINARY_ATTESTATION',
            'scopeRevision': 2,
            'sourceRoots': list(SOURCE_ROOTS), 'untrackedFilesIncluded': True,
            'excludedDirectories': sorted(EXCLUDED_DIRECTORIES), 'allowedExtensions': sorted(EXTENSIONS),
            'exclusionPolicy': 'BASENAME_EXCLUSIONS_EXCEPT_ARTIFACT_NAMES_INSIDE_AUTHORED_SRC',
            'authoredSrcDirectoryOverrides': sorted(AUTHORED_SRC_OVERRIDES),
            'specialFilenames': sorted(SPECIAL_FILENAMES), 'fileCount': len(hashes), 'totalBytes': total,
            'treeSha256': hashlib.sha256(canonical).hexdigest(), 'sourceSha256': dict(sorted(hashes.items()))}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-root', type=Path, default=ROOT)
    args = parser.parse_args(argv)
    try:
        print(json.dumps(fingerprint(args.source_root), sort_keys=True, ensure_ascii=False, indent=2))
    except (OSError, ValueError) as error:
        parser.exit(2, str(error) + '\n')


if __name__ == '__main__':
    main()
