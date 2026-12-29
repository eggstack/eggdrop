"""Reject planning and task artifacts in application source comments/docstrings."""
import ast
from pathlib import Path
import re
import tokenize

ROOT = Path(__file__).resolve().parents[1]
PLANNING = re.compile(r"\b(?:TODO|FIXME|HACK|XXX|M\d+[a-z]?|milestone|roadmap|future work|TaskItem|TaskTopic)\b|plans/", re.I)


def comments(path):
    if path.suffix == ".py":
        with path.open("rb") as source:
            for token in tokenize.tokenize(source.readline):
                if token.type == tokenize.COMMENT:
                    yield token.start[0], token.string
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                doc = ast.get_docstring(node)
                if doc:
                    yield getattr(node, "lineno", 1), doc
    else:
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if "//" in line:
                yield number, line.split("//", 1)[1]


def main():
    failures = []
    paths = [*ROOT.joinpath("python").rglob("*.py"), *ROOT.joinpath("src").rglob("*.rs")]
    for path in paths:
        for line, text in comments(path):
            if PLANNING.search(text):
                failures.append(f"{path.relative_to(ROOT)}:{line}: planning artifact in source comment/docstring")
    if failures:
        raise SystemExit("\n".join(failures))
    print(f"Source comment style passed ({len(paths)} files)")


if __name__ == "__main__":
    main()
