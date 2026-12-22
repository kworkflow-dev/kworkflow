import unittest

from readme_shell import extract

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


if __name__ == "__main__":
    unittest.main()
