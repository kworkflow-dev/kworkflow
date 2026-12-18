import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest

BUILDER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "build_skill_images.py")


class BuildTest(unittest.TestCase):
    def setUp(self):
        self.repo = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.repo)
        os.makedirs(os.path.join(self.repo, "hack"))
        shutil.copy(BUILDER, os.path.join(self.repo, "hack"))
        self.write("skills/demo/SKILL.md", "---\nname: demo\n---\nUse it.\n")
        self.write("skills/demo/references/schema.md", "# Schema\n")
        self.write("LICENSE", "Apache License\nVersion 2.0, January 2004\n")
        self.write("skills/demo/LICENSE", "Apache License\nVersion 2.0, January 2004\n")
        self.git("init", "-q")
        self.git("add", "-A")

    def write(self, path, text):
        path = os.path.join(self.repo, path)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write(text)

    def symlink(self, target, path):
        os.symlink(target, os.path.join(self.repo, path))
        self.git("add", "-A")

    def git(self, *args):
        subprocess.run(["git", "-C", self.repo, *args], check=True)

    def run_builder(self, repository="example/skills"):
        out = tempfile.mkdtemp(dir=self.repo)
        result = subprocess.run(
            [sys.executable, "-I", "-B", os.path.join(self.repo, "hack", "build_skill_images.py"), out],
            capture_output=True, text=True,
            env={**os.environ, "GITHUB_REPOSITORY": repository})
        return out, result

    def build(self):
        out, result = self.run_builder()
        self.assertEqual(result.returncode, 0, result.stderr)
        return out, dict(line.split() for line in result.stdout.splitlines())

    def assert_refused(self, message):
        _, result = self.run_builder()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(message, result.stderr)
        self.assertEqual(result.stdout, "")

    def test_untracked_files_and_file_modes_dont_change_the_digest(self):
        _, before = self.build()
        self.write("skills/demo/.DS_Store", "junk")
        self.write("skills/demo/notes.md", "untracked")
        os.chmod(os.path.join(self.repo, "skills/demo/SKILL.md"), 0o755)
        self.git("add", "skills/demo/SKILL.md")
        self.assertEqual(before, self.build()[1])

    def test_changed_content_gives_a_new_digest(self):
        _, before = self.build()
        self.write("skills/demo/references/schema.md", "# Schema v2\n")
        self.git("add", "-A")
        self.assertNotEqual(before, self.build()[1])

    def test_skill_sits_at_the_image_root_with_source_and_license_labels(self):
        out, digests = self.build()
        layout = os.path.join(out, "demo")

        def blob(digest):
            with open(os.path.join(layout, "blobs", "sha256", digest.split(":", 1)[1]), "rb") as f:
                return f.read()

        with open(os.path.join(layout, "index.json")) as f:
            self.assertEqual(json.load(f)["manifests"][0]["digest"], digests["demo"])
        manifest = json.loads(blob(digests["demo"]))
        config = json.loads(blob(manifest["config"]["digest"]))
        labels = {"org.opencontainers.image.source": "https://github.com/example/skills",
                  "org.opencontainers.image.licenses": "Apache-2.0"}
        self.assertEqual(config["config"]["Labels"], labels)
        self.assertEqual(manifest["annotations"], labels)
        [layer] = manifest["layers"]
        with tarfile.open(fileobj=io.BytesIO(blob(layer["digest"]))) as tar:
            self.assertEqual(tar.getnames(), ["LICENSE", "SKILL.md", "references", "references/schema.md"])

    def test_a_skill_without_the_license_is_refused(self):
        self.git("rm", "-qf", "skills/demo/LICENSE")
        self.assert_refused("skills/demo has no LICENSE in git's index")

    def test_a_skill_with_another_license_is_refused(self):
        self.write("skills/demo/LICENSE", "MIT License\n")
        self.git("add", "-A")
        self.assert_refused("skills/demo/LICENSE in git's index differs from LICENSE")

    def test_a_repository_without_skills_needs_no_license(self):
        self.git("rm", "-rqf", "skills", "LICENSE")
        _, result = self.run_builder()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "")

    def test_a_repository_without_a_license_is_refused(self):
        self.git("rm", "-qf", "LICENSE")
        self.assert_refused("LICENSE isn't in git's index")

    def test_a_license_other_than_apache_2_is_refused(self):
        self.write("LICENSE", "MIT License\n")
        self.write("skills/demo/LICENSE", "MIT License\n")
        self.git("add", "-A")
        self.assert_refused("LICENSE doesn't start with the Apache License 2.0 header")

    def test_refuses_to_run_without_a_repository(self):
        _, result = self.run_builder(repository="")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Set GITHUB_REPOSITORY", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_a_symlinked_file_is_refused(self):
        self.write("secret", "token")
        self.symlink("../../secret", "skills/demo/notes.md")
        self.assert_refused("skills/demo/notes.md is a symlink")

    def test_a_symlinked_directory_inside_a_skill_is_refused(self):
        self.write("elsewhere/notes.md", "outside the skill")
        self.symlink("../../elsewhere", "skills/demo/more")
        self.assert_refused("skills/demo/more is a symlink")

    def test_a_symlinked_skill_directory_is_refused(self):
        self.write("elsewhere/SKILL.md", "---\nname: other\n---\n")
        self.symlink("../elsewhere", "skills/other")
        self.assert_refused("skills/other is a symlink")


if __name__ == "__main__":
    unittest.main()
