#!/usr/bin/env python3
"""Set Title/Author/Subject/Keywords in the site's PDFs (papers and CV).

Run from the repo root:  python3 _scripts/pdf_metadata.py [--dry-run] [--only files/x.pdf ...]

Metadata comes from the front matter of _publications/*.md (preprint) and
_portfolio/*.md (pdf), plus files/CV.pdf from the author block in _config.yml.
Front matter is parsed with Ruby's YAML (Ruby is present wherever Jekyll is).

The script appends a standard PDF incremental update (a new Info object and a
small cross-reference section) and never rewrites the existing bytes, so page
content is untouched. Files whose metadata already matches are skipped, so it
is safe to rerun after replacing any PDF. Encrypted PDFs are skipped.
Needs poppler's pdfinfo (brew install poppler).
"""
import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone

RUBY_DUMP = r'''
require "date"; require "yaml"; require "json"
out = {"papers" => {}, "config" => YAML.safe_load(File.read("_config.yml", encoding: "UTF-8"), aliases: true)}
(Dir["_publications/*.md"] + Dir["_portfolio/*.md"]).sort.each do |f|
  s = File.read(f, encoding: "UTF-8")
  fm = s[/\A---\n(.*?)\n---/m, 1]
  out["papers"][f] = YAML.safe_load(fm, permitted_classes: [Date])
end
puts JSON.generate(out)
'''


def load_site_data():
    env = dict(os.environ, LANG="en_US.UTF-8", LC_ALL="en_US.UTF-8")
    res = subprocess.run(["ruby", "-e", RUBY_DUMP], capture_output=True, text=True, env=env, check=True)
    return json.loads(res.stdout)


def wanted_metadata(data):
    """Map PDF path on disk -> dict(Title, Author, Subject, Keywords)."""
    cfg, out = data["config"], {}
    for f, fm in data["papers"].items():
        path = fm.get("pdf") or fm.get("preprint")
        if not path or "://" in path:
            continue
        authors = fm.get("authors") or []
        year = str(fm.get("year") or str(fm.get("date", ""))[:4])
        if f.startswith("_publications/"):
            journal = fm.get("journal") or fm.get("venue") or ""
            status = fm.get("status")
            lead = "Accepted at" if status == "Accepted" else (f"{status} in" if status else "Published in")
            subject = f"Author's version. {lead} {journal}, {year}."
            if fm.get("doi"):
                subject += f" DOI: {fm['doi']}"
        else:
            subject = f"Working paper, {year}."
        out[path.lstrip("/")] = {
            "Title": fm["title"],
            "Author": ", ".join(authors),
            "Subject": subject,
            "Keywords": "; ".join(fm.get("keywords") or []),
        }
    a = cfg.get("author", {})
    out["files/CV.pdf"] = {
        "Title": f"{a.get('name')}, Curriculum Vitae",
        "Author": a.get("name", ""),
        "Subject": f"Curriculum vitae of {a.get('name')}, {a.get('job_title')}, {a.get('affiliation')}.",
        "Keywords": "; ".join(a.get("research_areas") or []),
    }
    return out


def pdfinfo(path, raw=False):
    args = ["pdfinfo", "-enc", "UTF-8"] + (["-rawdates"] if raw else []) + [path]
    res = subprocess.run(args, capture_output=True, text=True, encoding="utf-8", errors="replace")
    info = {}
    for line in res.stdout.splitlines():
        if ":" in line:
            k, v = line.split(":", 1)
            info[k.strip()] = v.strip()
    return info


def on_disk(path):
    """Actual file name on a case-insensitive disk (site links may differ in case)."""
    d, name = os.path.split(path)
    for entry in os.listdir(d or "."):
        if entry.lower() == name.lower():
            return os.path.join(d, entry)
    return path


def pdf_text_string(s):
    """Encode as a UTF-16BE hex string with BOM, valid for any characters."""
    return "<FEFF" + s.encode("utf-16-be").hex().upper() + ">"


def last_xref(data):
    i = data.rfind(b"startxref")
    if i < 0:
        raise ValueError("no startxref")
    m = re.match(rb"startxref\s+(\d+)", data[i:])
    return int(m.group(1))


def trailer_dict(data, xref_off):
    """Return (kind, dict_bytes) for the cross-reference section at xref_off."""
    head = data[xref_off:xref_off + 64]
    if head.startswith(b"xref"):
        t = data.find(b"trailer", xref_off)
        start = data.find(b"<<", t)
        end = data.find(b"startxref", start)
        return "table", data[start:end]
    m = re.match(rb"\s*\d+\s+\d+\s+obj", head)
    if m:
        s = data.find(b"stream", xref_off)
        return "stream", data[xref_off:s]
    raise ValueError("unrecognised cross-reference section")


def string_end(d, i):
    """End index of the PDF string (hex <...> or literal (...)) that starts at d[i]."""
    if d[i:i + 1] == b"<":
        j = d.find(b">", i)
        if j > 0:
            return j + 1
    elif d[i:i + 1] == b"(":
        depth, j = 0, i
        while j < len(d):
            c = d[j:j + 1]
            if c == b"\\":
                j += 2
                continue
            if c == b"(":
                depth += 1
            elif c == b")":
                depth -= 1
                if depth == 0:
                    return j + 1
            j += 1
    raise ValueError("unparsed /ID entry, skipped")


def id_entry(d):
    """Copy the trailer's /ID pair verbatim (hex or literal strings), or b"" if absent."""
    m = re.search(rb"/ID\s*\[\s*", d)
    if not m:
        return b""
    a = m.end()
    a_end = string_end(d, a)
    b = a_end
    while d[b:b + 1].isspace():
        b += 1
    b_end = string_end(d, b)
    k = b_end
    while d[k:k + 1].isspace():
        k += 1
    if d[k:k + 1] != b"]":
        raise ValueError("unparsed /ID entry, skipped")
    return b" /ID [" + d[a:a_end] + b" " + d[b:b_end] + b"]"


def build_update(data, meta, old_info):
    xref_off = last_xref(data)
    kind, d = trailer_dict(data, xref_off)
    if b"/Encrypt" in d:
        raise ValueError("encrypted PDF, skipped")
    root = re.search(rb"/Root\s+(\d+\s+\d+\s+R)", d).group(1)
    size = int(re.search(rb"/Size\s+(\d+)", d).group(1))
    # Some tools (e.g. pdfunite) write a /Size below the highest object number,
    # so take the larger of /Size and the highest "N G obj" found in the file.
    top = max((int(x) for x in re.findall(rb"(?m)^(\d+)\s+\d+\s+obj\b", data)), default=-1)
    id_part = id_entry(d)

    entries = [(k, pdf_text_string(v)) for k, v in meta.items() if v]
    for k in ("Creator", "Producer"):
        if old_info.get(k):
            entries.append((k, pdf_text_string(old_info[k])))
    if old_info.get("CreationDate", "").startswith("D:"):
        entries.append(("CreationDate", "(" + old_info["CreationDate"] + ")"))
    entries.append(("ModDate", "(D:" + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "Z)"))

    out = bytearray(data)
    if not out.endswith(b"\n"):
        out += b"\n"
    n = max(size, top + 1)
    info_off = len(out)
    out += (f"{n} 0 obj\n<< " + " ".join(f"/{k} {v}" for k, v in entries) + " >>\nendobj\n").encode("latin-1")

    if kind == "table":
        new_xref = len(out)
        out += b"xref\n" + f"{n} 1\n".encode() + f"{info_off:010d} 00000 n\r\n".encode()
        out += (b"trailer\n<< /Size " + str(n + 1).encode() + b" /Root " + root + b" /Info " + f"{n} 0 R".encode()
                + b" /Prev " + str(xref_off).encode() + id_part + b" >>\n")
    else:
        m_obj = n + 1
        new_xref = len(out)
        rows = bytes([1]) + info_off.to_bytes(4, "big") + b"\x00\x00" + bytes([1]) + new_xref.to_bytes(4, "big") + b"\x00\x00"
        out += (f"{m_obj} 0 obj\n<< /Type /XRef /Size {m_obj + 1} /Index [{n} 2] /W [1 4 2] /Root ".encode() + root
                + f" /Info {n} 0 R /Prev {xref_off}".encode() + id_part + f" /Length {len(rows)} >>\nstream\n".encode()
                + rows + b"\nendstream\nendobj\n")
    out += b"startxref\n" + str(new_xref).encode() + b"\n%%EOF\n"
    return bytes(out)


def main(argv):
    dry = "--dry-run" in argv
    only = [a for a in argv if a.endswith(".pdf")]
    targets = wanted_metadata(load_site_data())
    changed = 0
    for path, meta in sorted(targets.items()):
        if only and path not in only:
            continue
        if not os.path.exists(path):
            print(f"missing  {path}")
            continue
        path = on_disk(path)
        cur = pdfinfo(path)
        if all(cur.get(k, "") == v for k, v in meta.items()):
            print(f"ok       {path}")
            continue
        try:
            data = open(path, "rb").read()
            new = build_update(data, meta, pdfinfo(path, raw=True))
        except Exception as e:  # leave the file alone
            print(f"SKIPPED  {path}: {e}")
            continue
        if dry:
            print(f"would set {path}: {meta['Title']}")
            continue
        fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), suffix=".pdf")
        with os.fdopen(fd, "wb") as fh:
            fh.write(new)
        after = pdfinfo(tmp)
        if after.get("Title") != meta["Title"] or after.get("Pages") != cur.get("Pages"):
            os.unlink(tmp)
            print(f"FAILED   {path}: check after writing did not match, file left unchanged")
            continue
        os.replace(tmp, path)
        changed += 1
        print(f"updated  {path}: {meta['Title']}")
    print(f"{changed} file(s) updated")


if __name__ == "__main__":
    main(sys.argv[1:])
