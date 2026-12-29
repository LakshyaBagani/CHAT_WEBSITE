"""Takes out of the lines of a program what must not leave its machine.

    clean.py <file with secrets>... < lines > clean lines

Secrets, phone numbers and what people have written. Our services hide them
already; this is for everything else that logs, and for what nobody has thought
of. So of a line in JSON only the fields named here stay, and of other lines
nothing that is in quotes.
"""

import json
import re
import sys

KEEP = ("time", "level", "msg", "service", "instance", "err", "error", "code", "status", "method", "shard", "epoch", "panic")
LONGEST = 300  # of a line. Systems Manager shows 24,000 characters of an answer
HIDDEN = "[hidden]"

RULES = [
    (re.compile(pattern, re.IGNORECASE), new)
    for pattern, new in (
        (r"\beyJ[\w-]+\.[\w.-]+", HIDDEN),  # a login token
        (r"(\w://)[^/\s@]+@", rf"\1{HIDDEN}@"),
        (r"\b(bearer|basic)\s+\S+", rf"\1 {HIDDEN}"),
        # What people have written has spaces, so the rest of the line goes.
        (r"\b(text|body|message|content|caption|preview)\s*[=:].*", rf"\1={HIDDEN}"),
        (r"([\w-]*(?:password|passwd|secret|token|api_?key|access_?key|otp|cookie|credential|authorization)[\w-]*)[\"']?\s*[=:]\s*[\"']?[^\s,;&\"'}]+",
         rf"\1={HIDDEN}"),
        (r"\"[^\"]*\"?", f'"{HIDDEN}"'),
        (r"'[^']*'?", f"'{HIDDEN}'"),
        (r"\+\d[\d ()-]{5,}\d", HIDDEN),
        (r"(?<![\d.])\d{10,15}(?!\d)", HIDDEN),
        (r"[\w+/=-]{32,}", HIDDEN),  # keys
    )
]  # fmt: skip


def secrets(files):
    """All values of the files, the longest first: one can be a part of another."""
    found = set()
    for file in files:
        with open(file, encoding="utf-8") as f:
            found.update(line.rstrip("\n").partition("=")[2].strip("\"'") for line in f)
    return sorted((s for s in found if len(s) >= 6), key=len, reverse=True)


def scrub(text, known):
    for secret in known:
        text = text.replace(secret, HIDDEN)
    for pattern, new in RULES:
        text = pattern.sub(new, text)
    return text


def clean(line, known):
    try:
        fields = json.loads(line)
    except ValueError:
        fields = None
    if isinstance(fields, dict):
        kept = [f"{name}={scrub(str(fields[name]), known)}" for name in KEEP if name in fields]
        line = " ".join(kept) + (f" and {len(fields) - len(kept)} more" if len(fields) > len(kept) else "")
    else:
        line = scrub(line, known)
    return line[:LONGEST]


def main(files):
    known = secrets(files)
    for line in sys.stdin.buffer:
        print(clean(line.decode("utf-8", "replace").rstrip("\r\n"), known).encode("ascii", "replace").decode())


if __name__ == "__main__":
    main(sys.argv[1:])
