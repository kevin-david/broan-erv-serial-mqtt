"""Enforce the ban on bare isinstance references that Ruff misses."""

import ast
import subprocess
from pathlib import Path


def main() -> None:
    names = subprocess.check_output(("git", "ls-files", "-z", "*.py")).decode().split("\0")
    for name in filter(None, names):
        for node in ast.walk(ast.parse(Path(name).read_bytes())):
            match node:
                case ast.Name(id="isinstance", lineno=line):
                    raise SystemExit(f"{name}:{line}: use typed decoding instead of isinstance")
                case _:
                    continue


if __name__ == "__main__":
    main()
