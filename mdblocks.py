"""Extract the fenced code blocks of a lab page: mdblocks.py FILE LANG [INDEX...] (prints the selected blocks)."""
import re
import sys

path, lang, *idx = sys.argv[1:]
blocks = re.findall(r"^```" + lang + r"\n(.*?)^```", open(path).read(), re.S | re.M)
if not idx:
    for i, b in enumerate(blocks):
        print(f"--- [{i}] {b.splitlines()[0][:90] if b.strip() else ''}")
else:
    for i in idx:
        print(blocks[int(i)])
