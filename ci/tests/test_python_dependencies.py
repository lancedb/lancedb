import tomllib
import unittest
from pathlib import Path

from packaging.requirements import Requirement
from packaging.version import Version

REPO_ROOT = Path(__file__).resolve().parents[2]
PYPI = "https://pypi.org/simple"


class PythonDependenciesTest(unittest.TestCase):
    def setUp(self):
        with (REPO_ROOT / "python/pyproject.toml").open("rb") as f:
            self.project = tomllib.load(f)["project"]
        self.pylance = Requirement(self.project["optional-dependencies"]["pylance"][0])

    def test_pylance_extra_excludes_older_lance_majors(self):
        with (REPO_ROOT / "Cargo.toml").open("rb") as f:
            lance = tomllib.load(f)["workspace"]["dependencies"]["lance"]
        if "version" not in lance:
            self.skipTest("Local Lance checkout has no version requirement")
        major = Version(lance["version"].lstrip("=")).major
        for older_major in range(major):
            for suffix in (".0.0", ".0.0b6", ".999.999"):
                version = f"{older_major}{suffix}"
                with self.subTest(version=version):
                    self.assertFalse(
                        self.pylance.specifier.contains(version, prereleases=True),
                        f"The pylance extra must exclude Lance {version}; "
                        f"the bundled Lance is major {major}",
                    )

    def test_pylance_extra_accepts_tested_version(self):
        requirements = [
            Requirement(dep) for dep in self.project["optional-dependencies"]["tests"]
        ]
        tested = next(dep for dep in requirements if dep.name == "pylance")
        pin = next(spec for spec in tested.specifier if spec.operator == "==")
        self.assertTrue(
            self.pylance.specifier.contains(pin.version, prereleases=True),
            f"The tests and pylance extras must be installable together: {tested}",
        )

    def test_pylance_extra_requires_public_dense_cosine_distances(self):
        self.assertFalse(
            self.pylance.specifier.contains("16.0.0b12", prereleases=True),
            "PyLance 16.0.0b12 returns squared L2 distances for dense cosine PQ/SQ",
        )

    def test_pylance_extra_requires_store_level_read_boundary(self):
        self.assertFalse(
            self.pylance.specifier.contains("16.0.0b16", prereleases=True),
            "PyLance 16.0.0b16 still enforces single-table confinement on direct branch opens",
        )
        self.assertTrue(
            self.pylance.specifier.contains("17.0.0b1", prereleases=True),
            "PyLance 17.0.0b1 uses the store-level read boundary",
        )

    def test_only_named_packages_use_other_indexes(self):
        with (REPO_ROOT / "python/pyproject.toml").open("rb") as f:
            uv = tomllib.load(f)["tool"]["uv"]
        with (REPO_ROOT / "python/uv.lock").open("rb") as f:
            packages = tomllib.load(f)["package"]
        for index in uv.get("index", []):
            self.assertTrue(index.get("explicit"), f"{index['name']} is not explicit")
        other = {
            package["name"]
            for package in packages
            if package["source"].get("registry", PYPI) != PYPI
        }
        self.assertLessEqual(other, set(uv.get("sources", {})))


if __name__ == "__main__":
    unittest.main()
