# coding: utf-8
"""Check the VK dependency and the QMT compatibility documentation."""
import io
import os
import re
import unittest


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PYPROJECT = os.path.join(ROOT, "pyproject.toml")
README = os.path.join(ROOT, "README.md")


def _read(path):
    with io.open(path, encoding="utf-8") as handle:
        return handle.read()


class VkUpperBoundTest(unittest.TestCase):
    def test_the_vk_extra_has_an_upper_bound(self):
        line = [l for l in _read(PYPROJECT).splitlines()
                if l.strip().startswith("valkey = [")]
        self.assertTrue(line, "pyproject 里找不到 VK extra")
        self.assertRegex(line[0], r'"valkey>=\d+(?:\.\d+)*,<\d+"')

    def test_the_reason_is_written_down_next_to_the_constraint(self):
        """光有数字没有理由，下一个人会以为是随手写的然后删掉。"""
        text = _read(PYPROJECT)
        head = text.split("valkey = [")[0][-800:]
        self.assertIn("#245", head, "约束旁边没写为什么")


class ReadmeDocumentsTheConstraintsTest(unittest.TestCase):
    def test_python_minimum_is_312_in_package_and_readme(self):
        self.assertRegex(_read(PYPROJECT), r'requires-python = "(?:>=|==)3\.12')
        text = _read(README)
        self.assertIn("Python 3.12", text)


class Python312SeriesOnlyTest(unittest.TestCase):
    """项目只支持 3.12 系列：既不接受更早版本，也不接受 3.13+。"""

    def test_requires_python_pins_the_312_series(self):
        match = re.search(r'^requires-python\s*=\s*"([^"]+)"', _read(PYPROJECT), re.M)
        self.assertTrue(match, "pyproject 里找不到 requires-python")
        self.assertEqual(match.group(1).replace(" ", ""), ">=3.12,<3.13")

    def test_no_313_classifier(self):
        self.assertNotIn("Programming Language :: Python :: 3.13", _read(PYPROJECT))

    def test_runtime_guards_reject_other_series(self):
        guards = (
            os.path.join(ROOT, "src", "bigqmt_signal_trader", "__init__.py"),
            os.path.join(ROOT, "src", "BIGQMT_VK_DRYRUN.py"),
            os.path.join(ROOT, "scripts", "build_single_file.py"),
        )
        for path in guards:
            self.assertIn("sys.version_info[:2] != (3, 12)", _read(path), path)


if __name__ == "__main__":
    unittest.main()
