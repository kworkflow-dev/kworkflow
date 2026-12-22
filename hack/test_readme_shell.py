import os
import unittest

from readme_shell import extract, shell_blocks

DOC = """# Title

## Quickstart

```sh
echo one
```

Some prose.

```yaml
not: shell
```

```sh
echo <key>
```

## Install

```sh
echo install
```
"""

README = os.path.join(os.path.dirname(__file__), "..", "README.md")


class ExtractTest(unittest.TestCase):
    def test_prints_only_the_sections_shell_blocks(self):
        self.assertEqual(extract(DOC, "Quickstart"), "echo one\n\necho <key>\n")

    def test_replaces_each_old_string(self):
        self.assertEqual(extract(DOC, "Quickstart", [("<key>", "mock")]), "echo one\n\necho mock\n")

    def test_a_replacement_must_match_once(self):
        for old in ("<missing>", "echo"):
            with self.subTest(old=old), self.assertRaises(ValueError):
                extract(DOC, "Quickstart", [(old, "x")])

    def test_a_section_without_shell_blocks_fails(self):
        with self.assertRaises(ValueError):
            extract("## Quickstart\n\nprose\n", "Quickstart")

    def test_a_missing_section_fails(self):
        with self.assertRaises(ValueError):
            extract(DOC.replace("## Quickstart", "## Quick start"), "Quickstart")

    def test_a_block_it_would_not_run_fails(self):
        step = "kubectl apply -f crds.yaml"
        for block in (f"```bash\n{step}\n```", f"```console\n$ {step}\n```", f"```\n{step}\n```",
                      f"````shell\n{step}\n````", f"1. Apply:\n\n   ```sh\n   {step}\n   ```",
                      f"Apply:\n\n    {step}"):
            with self.subTest(block=block), self.assertRaises(ValueError):
                extract(DOC.replace("Some prose.", block), "Quickstart")

    def test_an_unclosed_block_fails(self):
        with self.assertRaises(ValueError):
            extract("## Quickstart\n\n```sh\necho one\n", "Quickstart")

    def test_a_tilde_fence_runs(self):
        self.assertEqual(extract("## Quickstart\n\n~~~sh\necho ```\n~~~\n", "Quickstart"), "echo ```\n")

    def test_a_heading_inside_a_block_does_not_end_the_section(self):
        doc = DOC.replace("echo <key>\n", "echo <key>\n## not a heading\necho two\n")
        self.assertEqual(extract(doc, "Quickstart"), "echo one\n\necho <key>\n## not a heading\necho two\n")

    def test_the_readme_quickstart_has_five_shell_blocks(self):
        with open(README) as f:
            self.assertEqual(len(shell_blocks(f.read(), "Quickstart")), 5)


if __name__ == "__main__":
    unittest.main()
