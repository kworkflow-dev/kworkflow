#!/usr/bin/env python3
"""Prints the shell blocks of one section of a Markdown file as one script.

  python3 hack/readme_shell.py README.md Quickstart [--replace OLD NEW]...

The section runs from the heading "## <section>" to the next "## " heading. Each ```sh block
in it is printed in order. Each --replace swaps OLD for NEW, and fails when OLD doesn't occur
exactly once, so CI notices when the README changes a line it replaces.
"""

import argparse
import re
import sys


def extract(markdown, section, replacements=()):
    lines = markdown.splitlines()
    start = lines.index(f"## {section}") + 1
    end = next((i for i in range(start, len(lines)) if lines[i].startswith("## ")), len(lines))
    blocks = re.findall(r"^```sh\n(.*?)^```$", "\n".join(lines[start:end]) + "\n", re.S | re.M)
    if not blocks:
        raise ValueError(f"no ```sh blocks under ## {section}")
    script = "\n".join(blocks)
    for old, new in replacements:
        if script.count(old) != 1:
            raise ValueError(f"{old!r} occurs {script.count(old)} times, not once")
        script = script.replace(old, new)
    return script


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("markdown")
    parser.add_argument("section")
    parser.add_argument("--replace", nargs=2, action="append", default=[], metavar=("OLD", "NEW"))
    args = parser.parse_args()
    with open(args.markdown) as f:
        try:
            print(extract(f.read(), args.section, args.replace), end="")
        except ValueError as e:
            sys.exit(f"{args.markdown}: {e}")


if __name__ == "__main__":
    main()
