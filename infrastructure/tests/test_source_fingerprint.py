"""Content identity must include untracked code without hashing outputs or credentials."""
import importlib.util
from pathlib import Path
import pytest


@pytest.fixture
def source_fingerprint():
    path=Path(__file__).with_name('source-fingerprint.py')
    spec=importlib.util.spec_from_file_location('source_fingerprint',path)
    module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module


def test_untracked_source_changes_identity_without_using_git(source_fingerprint,tmp_path):
    file=tmp_path/'cruise-control/cruise-control/src/main/java/NewUntracked.java'
    file.parent.mkdir(parents=True); file.write_text('final class NewUntracked {}')
    before=source_fingerprint.fingerprint(tmp_path)
    assert before['fileCount']==1
    assert 'cruise-control/cruise-control/src/main/java/NewUntracked.java' in before['sourceSha256']
    file.write_text('final class NewUntracked { int value; }')
    after=source_fingerprint.fingerprint(tmp_path)
    assert before['treeSha256']!=after['treeSha256']
    assert not (tmp_path/'.git').exists()


def test_output_cache_docs_and_credentials_do_not_affect_fingerprint(source_fingerprint,tmp_path):
    root=tmp_path/'infrastructure'; root.mkdir()
    (root/'Dockerfile.kafka').write_text('FROM example')
    (root/'setup.sh').write_text('true')
    initial=source_fingerprint.fingerprint(tmp_path)
    for folder in ('build','.gradle','.git','results','out','tmp','node_modules','__pycache__','docs','assets'):
        nested=root/folder; nested.mkdir()
        (nested/'ignored.java').write_text('ignored')
    for name in ('.env','.env.local','credentials.json','private.key'):
        (root/name).write_text('secret-value')
    assert source_fingerprint.fingerprint(tmp_path)==initial
    assert 'secret-value' not in str(initial)


def test_bounds_fail_instead_of_silently_truncating_sources(source_fingerprint,tmp_path,monkeypatch):
    root=tmp_path/'analysis'; root.mkdir()
    (root/'a.py').write_text('first')
    (root/'b.py').write_text('second')
    monkeypatch.setattr(source_fingerprint,'MAX_FILES',1)
    with pytest.raises(ValueError): source_fingerprint.fingerprint(tmp_path)


def test_result_store_interface_implementation_and_test_are_in_source_scope(source_fingerprint,tmp_path):
    paths=[
        'experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/results/ExperimentResultStore.java',
        'experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/results/FileExperimentResultStore.java',
        'experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/results/FinalControlStatusStoreTest.java',
    ]
    for relative in paths:
        file=tmp_path/relative;file.parent.mkdir(parents=True,exist_ok=True);file.write_text('authored source')
    result=source_fingerprint.fingerprint(tmp_path)
    assert set(result['sourceSha256'])==set(paths)
    assert result['fileCount']==3


@pytest.mark.parametrize('name',['results','out','build','tmp','docs','assets'])
def test_artifact_names_inside_authored_src_are_valid_packages(source_fingerprint,tmp_path,name):
    relative=f'cruise-control/cruise-control/src/main/java/example/{name}/Source.java'
    file=tmp_path/relative;file.parent.mkdir(parents=True);file.write_text('first')
    before=source_fingerprint.fingerprint(tmp_path)
    assert relative in before['sourceSha256']
    file.write_text('changed')
    assert source_fingerprint.fingerprint(tmp_path)['treeSha256']!=before['treeSha256']


def test_generated_outputs_stay_excluded_with_src_named_subtrees(source_fingerprint,tmp_path):
    included='experiment-platform/experiment-runner/src/main/resources/results/example.json'
    file=tmp_path/included;file.parent.mkdir(parents=True);file.write_text('{"input":true}')
    ignored=[
        'experiment-platform/experiment-runner/build/generated/src/Generated.java',
        'experiment-platform/experiment-runner/build/test-results/test/report.xml',
        'analysis/out/results/summary.json',
        'infrastructure/results/raw.json',
        'cruise-control/results/src/main/java/NotAuthored.java',
    ]
    for relative in ignored:
        file=tmp_path/relative;file.parent.mkdir(parents=True,exist_ok=True);file.write_text('not selected')
    result=source_fingerprint.fingerprint(tmp_path)
    assert set(result['sourceSha256'])=={included}


def test_cache_and_credential_exclusions_stay_active_inside_src(source_fingerprint,tmp_path):
    base=tmp_path/'experiment-platform/module/src/main/resources'
    for name in ('secrets','.secrets','credentials','.git','.gradle','__pycache__','node_modules'):
        folder=base/name;folder.mkdir(parents=True);(folder/'not-source.json').write_text('private')
    (base/'credentials.json').write_text('private')
    assert source_fingerprint.fingerprint(tmp_path)['fileCount']==0
