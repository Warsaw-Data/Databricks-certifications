import re
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1] / "data-enginer associate cert" / "Serverless"
NOTEBOOK_SUFFIXES = {".py", ".sql"}
SEPARATOR = re.compile(r"^(?:#|--) COMMAND ----------\s*$", re.MULTILINE)

# Patterns that must not appear in executable cells of the serverless notebooks.
BANNED_CODE = {
    r"dbacademy": "Academy helper library",
    r"%pip": "notebook library installs",
    r"dbfs:|/dbfs\b": "DBFS paths",
    r"\$\{\s*da\.": "SQL ${da.*} substitution",
    r"hive_metastore": "hive_metastore",
    r"\.rdd\b|sparkContext": "RDD / SparkContext",
    r"input_file_name": "input_file_name()",
    r"DA\.client": "Academy REST client",
    r"processingTime|Trigger\.ProcessingTime|Trigger\.Continuous": "unsupported streaming triggers",
    r"createGlobalTempView|global_temp|GLOBAL\s+TEMP": "global temp views",
    r"(?i)\bLOCATION\s+['\"`]": "external table locations",
    r"spark\.conf\.set\(": "setting Spark confs",
    r"dbutils\.entry_point": "dbutils.entry_point",
    r"mnt/": "DBFS mounts",
}


def notebooks():
    return sorted(p for p in ROOT.rglob("*") if p.is_file() and p.suffix in NOTEBOOK_SUFFIXES)


def marker(path):
    return "--" if path.suffix == ".sql" else "#"


def split_cells(path):
    text = path.read_text(encoding="utf-8")
    return SEPARATOR.split(text)


def unmagic(line, path):
    prefix = f"{marker(path)} MAGIC"
    stripped = line.strip()
    if stripped.startswith(prefix):
        return stripped[len(prefix):].lstrip(" ")
    return None


def is_markdown(cell, path):
    for line in cell.splitlines():
        if not line.strip() or line.strip() == f"{marker(path)} Databricks notebook source":
            continue
        magic = unmagic(line, path)
        return magic is not None and magic.startswith("%md")
    return False


def code_lines(cell, path):
    """Executable lines of a code cell: comments and the %-magic prefix are removed."""
    lines = []
    for line in cell.splitlines():
        magic = unmagic(line, path)
        if magic is not None:
            line = magic
        stripped = line.strip()
        if stripped.startswith(marker(path)) or not stripped or stripped.startswith("%"):
            continue
        lines.append(line)
    return lines


class ServerlessNotebookTests(unittest.TestCase):
    def test_notebooks_exist(self):
        self.assertTrue(notebooks(), "no serverless notebooks found")

    def test_notebook_header_and_line_endings(self):
        for path in notebooks():
            raw = path.read_bytes()
            self.assertFalse(raw.startswith(b"\xef\xbb\xbf"), f"{path}: BOM")
            self.assertNotIn(b"\r", raw, f"{path}: CRLF line endings")
            first = raw.decode("utf-8").splitlines()[0]
            self.assertEqual(first, f"{marker(path)} Databricks notebook source", f"{path}: header")

    def test_python_notebooks_parse(self):
        for path in notebooks():
            if path.suffix != ".py":
                continue
            for number, cell in enumerate(split_cells(path)):
                if is_markdown(cell, path):
                    continue
                lines = []
                for line in cell.splitlines():
                    magic = unmagic(line, path)
                    if magic is not None:
                        lines.append("pass  # magic cell")
                    else:
                        lines.append(line)
                if any(unmagic(line, path) is not None for line in cell.splitlines()):
                    continue
                try:
                    compile("\n".join(lines), f"{path}#cell{number}", "exec")
                except SyntaxError as e:
                    self.fail(f"{path} cell {number}: {e}")

    def test_no_unsupported_constructs_in_code_cells(self):
        failures = []
        for path in notebooks():
            for number, cell in enumerate(split_cells(path)):
                if is_markdown(cell, path):
                    continue
                for line in code_lines(cell, path):
                    for pattern, reason in BANNED_CODE.items():
                        if re.search(pattern, line):
                            failures.append(f"{path.relative_to(ROOT)} cell {number}: {reason}: {line.strip()[:100]}")
        self.assertEqual(failures, [], "\n" + "\n".join(failures))

    def test_outdated_disclaimers_have_links(self):
        failures = []
        for path in notebooks():
            for number, cell in enumerate(split_cells(path)):
                for line in cell.splitlines():
                    if "may be outdated" in line and not re.search(r"\]\(https://[^)\s]+\)", line):
                        failures.append(f"{path.relative_to(ROOT)} cell {number}")
        self.assertEqual(failures, [])

    def test_run_targets_exist(self):
        failures = []
        for path in notebooks():
            for line in path.read_text(encoding="utf-8").splitlines():
                m = re.match(rf"^{re.escape(marker(path))} MAGIC %run\s+(\S+)", line)
                if not m:
                    continue
                target = (path.parent / m.group(1)).resolve()
                if not any(target.with_name(target.name + s).exists() for s in NOTEBOOK_SUFFIXES) and not target.exists():
                    failures.append(f"{path.relative_to(ROOT)} -> {m.group(1)}")
        self.assertEqual(failures, [])


if __name__ == "__main__":
    unittest.main()
