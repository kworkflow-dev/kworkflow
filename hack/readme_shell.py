#!/usr/bin/env python3
"""Prints the shell blocks of one section of a Markdown file as one script.

  python3 hack/readme_shell.py README.md Quickstart [--replace OLD NEW]...

The section runs from the heading "## <section>" to the next "## " heading outside a code
block. Each ```sh block in it is printed in order. Any other code block in the section,
fenced or indented, is an error unless its info string is in SKIPPED
(test_a_block_it_would_not_run_fails). Each --replace swaps OLD for NEW, and fails when OLD doesn't occur
exactly once, so CI notices when the README changes a line it replaces.
"""

import argparse
import re
import sys

SKIPPED = {"yaml"}
FENCE = re.compile(r"^( *)(`{3,}|~{3,})(.*)$")


def shell_blocks(markdown, section):
    lines = markdown.splitlines()
    if f"## {section}" not in lines:
        raise ValueError(f"no ## {section} heading")
    i = lines.index(f"## {section}") + 1
    blocks = []
    while i < len(lines) and not lines[i].startswith("## "):
        line, i = lines[i], i + 1
        if re.match(r"( {4}|\t)", line) and line.strip():
            raise ValueError(f"line {i}: an indented line under ## {section} may be a code block; unindent it")
        fence = FENCE.match(line)
        if not fence:
            continue
        indent, marker, info = fence.group(1), fence.group(2), fence.group(3).strip()
        close = re.compile(rf"^ {{0,3}}{marker[0]}{{{len(marker)},}}\s*$")
        end = next((j for j in range(i, len(lines)) if close.match(lines[j])), None)
        if end is None:
            raise ValueError(f"line {i}: the code block never closes")
        if indent or (info != "sh" and info not in SKIPPED):
            raise ValueError(f"line {i}: a code block with info string {info!r} under ## {section}. "
                             "Make it an unindented ```sh block, or add its info string to SKIPPED")
        if info == "sh":
            blocks.append("\n".join(lines[i:end]) + "\n")
        i = end + 1
    return blocks


def extract(markdown, section, replacements=()):
    blocks = shell_blocks(markdown, section)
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
