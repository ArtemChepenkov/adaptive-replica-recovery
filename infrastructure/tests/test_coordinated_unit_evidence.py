"""An incomplete, skipped or stale test run must not become lifecycle evidence."""
import importlib.util
from pathlib import Path
import xml.etree.ElementTree as ET
import pytest

PATH = Path(__file__).with_name("export-coordinated-unit-evidence.py")


def module():
    spec = importlib.util.spec_from_file_location("unit_evidence_export", PATH)
    loaded = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


def arrange(tmp_path, exporter):
    root, compiled, reports = tmp_path / "workspace", tmp_path / "compiled", tmp_path / "reports"
    reports.mkdir()
    for relative in exporter.SOURCE_FILES:
        source = root / relative
        mirror = compiled / Path(relative).relative_to("cruise-control")
        source.parent.mkdir(parents=True, exist_ok=True)
        mirror.parent.mkdir(parents=True, exist_ok=True)
        source.write_text("verified source\n", encoding="utf-8")
        mirror.write_bytes(source.read_bytes())
    for name, tests in exporter.REQUIRED_TESTS.items():
        suite = ET.Element("testsuite", name=name, tests=str(len(tests)), failures="0", errors="0", skipped="0")
        for test in tests:
            ET.SubElement(suite, "testcase", name=test)
        ET.ElementTree(suite).write(reports / ("TEST-" + name + ".xml"))
    return root, compiled, reports


def test_exports_only_passed_current_source_and_qualified_component_claims(tmp_path):
    exporter = module()
    root, compiled, reports = arrange(tmp_path, exporter)
    output = root / "results" / "proof"
    result = exporter.export(root, compiled, reports, output)
    assert result["provenance"] == "DETERMINISTIC_COMPONENT_TESTS"
    assert result["claims"]["workersStopped"] is True
    assert result["claims"]["lateWritesAfterStop"] == 0
    assert all((root / row["path"]).is_file() for row in result["reports"])
    assert (output / "partial-apply" / "evidence.json").is_file()
    with pytest.raises(ValueError, match="fresh"):
        exporter.export(root, compiled, reports, output)


def test_skipped_test_or_changed_source_cannot_export_a_success(tmp_path):
    exporter = module()
    root, compiled, reports = arrange(tmp_path, exporter)
    relative = exporter.SOURCE_FILES[0]
    (root / relative).write_text("changed", encoding="utf-8")
    with pytest.raises(ValueError, match="source"):
        exporter.export(root, compiled, reports, root / "results" / "stale")
    (root / relative).write_text("verified source\n", encoding="utf-8")
    path = next(reports.glob("*.xml"))
    tree = ET.parse(path)
    ET.SubElement(tree.getroot().find("testcase"), "skipped")
    tree.write(path)
    with pytest.raises(ValueError, match="passed"):
        exporter.export(root, compiled, reports, root / "results" / "skipped")
