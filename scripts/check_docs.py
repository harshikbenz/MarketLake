"""Check repository-relative Markdown targets and the mandatory phase lesson."""

import re
from pathlib import Path

root = Path(__file__).resolve().parents[1]
documents = [*root.glob("*.md"), *root.glob("docs/**/*.md")]
for doc in documents:
    for link in re.findall(r"\]\(([^)]+)\)", doc.read_text()):
        if link.startswith(("https://", "http://", "#")):
            continue
        path = (doc.parent / link.split("#")[0]).resolve()
        if not path.is_relative_to(root) or not path.is_file():
            raise SystemExit(f"{doc.name} links to missing file {link}")
for name in (
    "README",
    "phase_0",
    "phase_1",
    "phase_2",
    "phase_3",
    "phase_4",
    "phase_5",
    "phase_6",
    "phase_7",
    "phase_8",
    "phase_9",
    "phase_10",
    "phase_11",
    "solutions",
):
    if not (root / f"docs/learning/{name}.md").is_file():
        raise SystemExit(f"missing learning resource {name}")
for name in (
    "interview/portfolio",
    "interview/README",
    "release",
    "recovery-demo",
    "phase-5",
    "phase-10",
    "phase-11",
):
    if not (root / f"docs/{name}.md").is_file():
        raise SystemExit(f"missing release resource {name}")
print(f"Checked local file links in {len(documents)} documents")
