#!/usr/bin/env python3
"""Convert the LaTeX CV (res.cls based) into an HTML fragment.

Usage: python3 _scripts/cv_to_html.py <path/to/CV.tex> _includes/cv-text.html

Standard library only. Output is deterministic. The name/contact header
(everything before \\begin{resume}) is omitted, `comment` environments are
dropped, and e-mail addresses / phone numbers are removed from the output.
Unknown macros are reported on stderr (their argument text is kept).
"""
import html
import re
import sys
import unicodedata
import urllib.parse

HFILL = '\x01'
BR = '\x02'
PCT = '\x03'

LIST_ENVS = {'itemize', 'enumerate', 'description'}

DROP_WITH_ARG = {
    'vspace', 'hspace', 'color', 'pagestyle', 'thispagestyle', 'vbox',
    'phantom', 'vphantom', 'hphantom', 'label', 'setlength', 'addtolength',
    'address', 'Address', 'index', 'hypersetup', 'setcounter', 'markboth',
}
DROP_NOARG = {
    'Large', 'large', 'LARGE', 'Huge', 'huge', 'small', 'footnotesize',
    'scriptsize', 'tiny', 'normalsize', 'normalfont', 'rmfamily', 'sffamily',
    'smallskip', 'medskip', 'bigskip', 'noindent', 'indent', 'hfil', 'vfill',
    'vfil', 'newpage', 'clearpage', 'pagebreak', 'relax', 'centering',
    'raggedright', 'raggedleft', 'hrule', 'hoffset', 'moveleft', 'moveright',
    'resumewidth', 'Letter', 'Telephone', 'protect', 'strut', 'nopagebreak',
    'null', 'ignorespaces', 'upshape', 'mdseries', 'selectfont',
}
SWITCH = {'bf': 'strong', 'bfseries': 'strong', 'it': 'em', 'em': 'em',
          'itshape': 'em', 'sl': 'em', 'slshape': 'em'}
WRAP_ARG = {'textbf': 'strong', 'textit': 'em', 'emph': 'em', 'textsl': 'em',
            'textsc': None, 'textrm': None, 'textsf': None, 'texttt': None,
            'textup': None, 'textnormal': None, 'underline': None,
            'uline': None, 'mbox': None, 'hbox': None, 'text': None,
            'mathrm': None, 'mathbf': None, 'mathit': None, 'centerline': None,
            'textmd': None, 'footnotesize': None}
SYMBOLS = {
    'ss': 'ß', 'o': 'ø', 'O': 'Ø', 'ae': 'æ', 'AE': 'Æ', 'oe': 'œ',
    'OE': 'Œ', 'aa': 'å', 'AA': 'Å', 'l': 'ł', 'L': 'Ł', 'i': 'ı', 'j': 'ȷ',
    'ldots': '…', 'dots': '…', 'textellipsis': '…', 'LaTeX': 'LaTeX',
    'TeX': 'TeX', 'textbackslash': '\\', 'textendash': '–',
    'textemdash': '—', 'textbullet': '•', 'copyright': '©', 'S': '§',
    'P': '¶', 'dag': '†', 'ddag': '‡', 'pounds': '£', 'euro': '€',
    'textasciitilde': '~', 'textquotedblleft': '“',
    'textquotedblright': '”', 'textquoteright': '’', 'textquoteleft': '‘',
}
MATH_SYMBOLS = {
    'times': '×', 'ge': '≥', 'geq': '≥', 'le': '≤', 'leq': '≤', 'pm': '±',
    'cdot': '·', 'ldots': '…', 'dots': '…', 'circ': '°', 'ne': '≠',
    'neq': '≠', 'approx': '≈', 'sim': '~', 'rightarrow': '→',
    'to': '→', 'leftarrow': '←', 'alpha': 'α', 'beta': 'β', 'gamma': 'γ',
    'delta': 'δ', 'lambda': 'λ', 'mu': 'μ', 'pi': 'π', 'sigma': 'σ',
    'infty': '∞', 'dagger': '†', 'ast': '*', 'star': '*',
}
MATH_ARG_TEXT = {'text', 'mathrm', 'mathbf', 'mathit', 'textrm', 'textbf',
                 'textit', 'mbox', 'mathsf', 'mathbb', 'mathcal'}
ACCENT_SYMBOLS = {"'": '\u0301', '`': '\u0300', '^': '\u0302', '"': '\u0308',
                  '~': '\u0303', '=': '\u0304', '.': '\u0307'}
ACCENT_LETTERS = {'c': '\u0327', 'v': '\u030c', 'u': '\u0306', 'H': '\u030b',
                  'k': '\u0328', 'r': '\u030a', 'd': '\u0323', 'b': '\u0331'}
SMALL_WORDS = {'a', 'an', 'and', 'as', 'at', 'but', 'by', 'for', 'in', 'nor',
               'of', 'on', 'or', 'the', 'to', 'with', 'via', 'vs'}
SUFFIX_FRAGMENTS = {'tion', 'tions', 'ment', 'ments', 'ing', 'ings', 'ness',
                    'ship', 'ships', 'ence', 'ences', 'ance', 'ances', 'ity',
                    'ities', 'ation', 'ations', 'ally', 'ive', 'ives', 'ous',
                    'ure', 'ures', 'ics', 'ism', 'ist', 'ists', 'ize', 'ized'}

EMAIL_RE = re.compile(r'[\w.+-]+@[\w-]+(?:\.[\w-]+)+')
PHONE_RE = re.compile(r'^(?:\+\d[\d\s().-]{7,}|\(?\d{3}\)?[\s.-]?\d{3}[\s.-]\d{4})$')
LABEL_RE = re.compile(r'^(?:e-?mail|phone|tel(?:ephone)?|fax|mobile|cell)\s*:?\s*$', re.I)
ENV_RE = re.compile(r'\\begin\{([A-Za-z]+\*?)\}')


def esc(t):
    return html.escape(t, quote=False)


def read_group(s, i):
    """s[i] must be '{'. Return (raw content, index after the closing brace)."""
    depth = 0
    j = i
    n = len(s)
    while j < n:
        c = s[j]
        if c == '\\':
            j += 2
            continue
        if c == '{':
            depth += 1
        elif c == '}':
            depth -= 1
            if depth == 0:
                return s[i + 1:j], j + 1
        j += 1
    return s[i + 1:], n


def preprocess(src):
    # Keep % inside \href/\url arguments (e.g. percent-encoded URLs).
    src = re.sub(r'\\(?:href|url)\s*\{[^}]*\}',
                 lambda m: m.group(0).replace('%', PCT), src)
    src = re.sub(r'^[ \t]*(?<!\\)%[^\n]*\n?', '', src, flags=re.M)
    src = re.sub(r'(?<!\\)%[^\n]*', '', src)
    src = src.replace(PCT, '%')
    src = re.sub(r'\\begin\{comment\}.*?\\end\{comment\}', '', src, flags=re.S)
    src = re.sub(r'\\moveleft\s*-?[\d.]*\s*\\hoffset', '', src)
    src = re.sub(r'\\hrule(?:\s*(?:width|height|depth)\s*(?:\\[A-Za-z]+|-?[\d.]+\s*[a-z]{2}))*', '', src)
    m = re.search(r'\\begin\{resume\}(.*)\\end\{resume\}', src, re.S)
    if m:
        return m.group(1)
    m = re.search(r'\\begin\{document\}(.*)\\end\{document\}', src, re.S)
    return m.group(1) if m else src


class Converter:
    def __init__(self, body):
        self.body = body
        self.unknown = {}
        self.vocab = set(w.lower() for w in re.findall(r'[A-Za-z]+', body))

    def note(self, name):
        self.unknown[name] = self.unknown.get(name, 0) + 1

    # ---------------------------------------------------------------- text
    def typo(self, t):
        t = t.replace('---', '\u2014').replace('--', '\u2013')
        t = t.replace('``', '\u201c').replace("''", '\u201d')
        t = t.replace('~', ' ')
        t = re.sub(r'(?<=[\s(\[])"', '\u201c', t)
        t = t.replace('"', '\u201d')
        t = re.sub(r"(?<=[\s(\[])'", '\u2018', t)
        t = t.replace("'", '\u2019').replace('`', '\u2018')
        t = re.sub(r'([A-Za-z]+)-([a-z]+)', self.join_hyphen, t)
        return t

    def join_hyphen(self, m):
        a, b = m.group(1), m.group(2)
        if (a + b).lower() in self.vocab:
            return a + b
        return m.group(0)

    def accent(self, s, j, comb):
        """Apply a combining accent to the argument starting at s[j]."""
        n = len(s)
        while j < n and s[j] == ' ':
            j += 1
        if j >= n:
            return '', j
        if s[j] == '{':
            arg, j = read_group(s, j)
            arg = arg.strip()
        elif s[j] == '\\':
            m = re.match(r'\\([A-Za-z]+)', s[j:])
            if m:
                arg = {'i': 'i', 'j': 'j'}.get(m.group(1), '')
                j += m.end()
            else:
                arg, j = s[j + 1:j + 2], j + 2
        else:
            arg, j = s[j], j + 1
        arg = re.sub(r'\\([ij])(?![A-Za-z])', r'\1', arg)
        if not arg:
            return comb.lstrip('\u0300') and '', j
        return unicodedata.normalize('NFC', arg[0] + comb) + arg[1:], j

    def math(self, m):
        out = []
        i = 0
        n = len(m)
        while i < n:
            c = m[i]
            if c in '^_':
                tag = 'sup' if c == '^' else 'sub'
                i += 1
                while i < n and m[i] == ' ':
                    i += 1
                if i < n and m[i] == '{':
                    arg, i = read_group(m, i)
                elif i < n and m[i] == '\\':
                    mm = re.match(r'\\[A-Za-z]+|\\.', m[i:])
                    arg, i = mm.group(0), i + mm.end()
                elif i < n:
                    arg, i = m[i], i + 1
                else:
                    arg = ''
                inner = self.math(arg)
                if inner:
                    out.append('<%s>%s</%s>' % (tag, inner, tag))
            elif c == '\\':
                mm = re.match(r'\\([A-Za-z]+)', m[i:])
                if mm:
                    name = mm.group(1)
                    i += mm.end()
                    if name in MATH_ARG_TEXT:
                        while i < n and m[i] == ' ':
                            i += 1
                        if i < n and m[i] == '{':
                            arg, i = read_group(m, i)
                            out.append(self.math(arg))
                    elif name in MATH_SYMBOLS:
                        out.append(esc(MATH_SYMBOLS[name]))
                    elif name in ('left', 'right', 'displaystyle'):
                        pass
                    else:
                        self.note(name)
                else:
                    ch = m[i + 1:i + 2]
                    i += 2
                    if ch in ('$', '&', '%', '#', '_', '{', '}'):
                        out.append(esc(ch))
                    elif ch in (',', ';', ':', ' '):
                        out.append(' ')
            elif c in '{}':
                i += 1
            elif c == '~':
                out.append(' ')
                i += 1
            elif c.isspace():
                i += 1
            else:
                out.append(esc(c))
                i += 1
        return ''.join(out)

    # ------------------------------------------------------------- inline
    def group(self, s, i, stop):
        out = []
        closers = []
        buf = []
        n = len(s)

        def flush():
            if buf:
                out.append(esc(self.typo(''.join(buf))))
                del buf[:]

        while i < n:
            c = s[i]
            if c == '}':
                i += 1
                if stop:
                    break
                continue
            if c == '{':
                flush()
                inner, i = self.group(s, i + 1, True)
                out.append(inner)
                continue
            if c == '$':
                flush()
                j = i + 1
                while j < n and not (s[j] == '$' and s[j - 1] != '\\'):
                    j += 1
                out.append(self.math(s[i + 1:j]))
                i = j + 1
                continue
            if c == '\\':
                flush()
                i = self.command(s, i, out, closers)
                continue
            buf.append(c)
            i += 1
        flush()
        out.extend(reversed(closers))
        return ''.join(out), i

    def arg(self, s, j):
        """Parse a mandatory argument rendered as inline html."""
        n = len(s)
        while j < n and s[j] in ' \t\n':
            j += 1
        if j < n and s[j] == '{':
            inner, j = self.group(s, j + 1, True)
            return inner, j
        return '', j

    def raw_arg(self, s, j):
        n = len(s)
        while j < n and s[j] in ' \t\n':
            j += 1
        if j < n and s[j] == '{':
            return read_group(s, j)
        return '', j

    def skip_ws(self, s, j):
        while j < len(s) and s[j] in ' \t\n':
            j += 1
        return j

    def command(self, s, i, out, closers):
        n = len(s)
        j = i + 1
        if j >= n:
            return n
        c = s[j]
        if not c.isalpha():
            j += 1
            if c == '\\':
                m = re.match(r'\*?[ \t]*(\[[^\]\n]*\])?', s[j:])
                out.append(BR)
                return j + m.end()
            if c in '&%$#_{}':
                out.append(esc(c))
                return j
            if c in ACCENT_SYMBOLS:
                txt, j = self.accent(s, j, ACCENT_SYMBOLS[c])
                out.append(esc(txt))
                return j
            if c in ' \n\t,;:':
                out.append(' ')
            elif c in '-!/@>':
                pass
            else:
                out.append(esc(c))
            return j
        m = re.match(r'[A-Za-z]+', s[j:])
        name = m.group(0)
        j += m.end()
        star = j < n and s[j] == '*'
        if name in ACCENT_LETTERS and j < n and s[j] in ' {\\':
            txt, j = self.accent(s, j, ACCENT_LETTERS[name])
            out.append(esc(txt))
            return j
        if name in WRAP_ARG:
            inner, j = self.arg(s, j)
            tag = WRAP_ARG[name]
            if inner.strip():
                out.append('<%s>%s</%s>' % (tag, inner, tag) if tag else inner)
            return j
        if name == 'href':
            url, j = self.raw_arg(s, j)
            text, j = self.arg(s, j)
            url = self.clean_url(url)
            if not text.strip():
                text = esc(url)
            out.append('<a href="%s">%s</a>' % (html.escape(url, quote=True), text))
            return j
        if name == 'url':
            url, j = self.raw_arg(s, j)
            url = self.clean_url(url)
            out.append('<a href="%s">%s</a>' % (html.escape(url, quote=True), esc(url)))
            return j
        if name == 'textcolor':
            _, j = self.raw_arg(s, j)
            inner, j = self.arg(s, j)
            out.append(inner)
            return j
        if name == 'color':
            j = self.skip_ws(s, j)
            if j < n and s[j] == '[':
                j = s.find(']', j) + 1 or n
            _, j = self.raw_arg(s, j)
            return j
        if name in DROP_WITH_ARG:
            if star:
                j += 1
            j = self.skip_ws(s, j)
            if j < n and s[j] == '[':
                k = s.find(']', j)
                j = k + 1 if k >= 0 else n
            _, j = self.raw_arg(s, j)
            return j
        if name in ('hfill', 'hfil', 'hfilll'):
            out.append(HFILL)
            return self.skip_ws(s, j)
        if name in ('newline', 'par'):
            out.append(BR)
            return self.skip_ws(s, j)
        if name in SWITCH:
            tag = SWITCH[name]
            out.append('<%s>' % tag)
            closers.append('</%s>' % tag)
            return self.skip_ws(s, j)
        if name in DROP_NOARG:
            return self.skip_ws(s, j)
        if name in SYMBOLS:
            out.append(esc(SYMBOLS[name]))
            return self.skip_ws(s, j) if name not in ('LaTeX', 'TeX') else j
        if name in ('begin', 'end'):
            _, j = self.raw_arg(s, j)
            self.note('\\%s{...} (inline)' % name)
            return j
        if name == 'item':
            return j
        self.note(name)
        return j

    def clean_url(self, url):
        url = re.sub(r'\s+', '', url)
        url = re.sub(r'\\([%_#&])', r'\1', url)
        p = urllib.parse.urlparse(url)
        if p.netloc.lower().endswith('safelinks.protection.outlook.com'):
            q = urllib.parse.parse_qs(p.query)
            if q.get('url'):
                return q['url'][0]
        return url

    def finish(self, h):
        """Turn an inline html string with sentinels into a list of lines."""
        h = re.sub(r'[ \t\r\n]+', ' ', h)
        h = re.sub(r'(<(?:a|strong|em)\b[^>]*>) +', r' \1', h)
        h = re.sub(r' +(</(?:a|strong|em)>)', r'\1 ', h)
        h = re.sub(r' {2,}', ' ', h)
        lines = []
        for line in h.split(BR):
            line = line.strip()
            if HFILL in line:
                left, right = line.split(HFILL, 1)
                right = right.replace(HFILL, ' ').strip()
                left = left.strip()
                if right:
                    span = '<span class="cv-date">%s</span>' % right
                    line = (left + ' ' + span) if left else span
                else:
                    line = left
            line = self.strip_contact(line)
            line = line.strip()
            if line and re.sub(r'<[^>]*>', '', line).strip():
                lines.append(line)
        return lines

    def strip_contact(self, line):
        line = re.sub(r'<a href="mailto:[^"]*">.*?</a>', '', line)
        line = EMAIL_RE.sub('', line)
        text = html.unescape(re.sub(r'<[^>]*>', '', line)).strip()
        text = text.replace('\u00a0', ' ')
        if LABEL_RE.match(text) or PHONE_RE.match(text):
            return ''
        m = re.match(r'^(?:e-?mail|phone|tel(?:ephone)?|fax)\s*:?\s*(.*)$', text, re.I)
        if m and PHONE_RE.match(m.group(1).strip()):
            return ''
        return line

    def inline_lines(self, s):
        h, _ = self.group(s, 0, False)
        return self.finish(h)

    # -------------------------------------------------------------- blocks
    def find_end(self, s, pos, name):
        depth = 1
        pat = re.compile(r'\\(begin|end)\{' + re.escape(name) + r'\}')
        for m in pat.finditer(s, pos):
            depth += 1 if m.group(1) == 'begin' else -1
            if depth == 0:
                return m.start(), m.end()
        return len(s), len(s)

    def split_chunks(self, s):
        chunks = []
        pos = 0
        while True:
            m = ENV_RE.search(s, pos)
            if not m:
                chunks.append(('text', s[pos:]))
                return chunks
            e0, e1 = self.find_end(s, m.end(), m.group(1))
            chunks.append(('text', s[pos:m.start()]))
            chunks.append(('env', m.group(1), s[m.end():e0]))
            pos = e1

    def strip_env_args(self, name, body):
        b = body.lstrip()
        if b.startswith('['):
            k = b.find(']')
            if k >= 0:
                b = b[k + 1:]
        if name in ('minipage', 'tabular', 'multicols', 'tabularx'):
            b = b.lstrip()
            if b.startswith('{'):
                _, k = read_group(b, 0)
                b = b[k:]
        return b

    def paragraphs(self, text):
        out = []
        for p in re.split(r'\n[ \t]*\n\s*', text):
            lines = self.inline_lines(p)
            if lines:
                out.append('<p>' + '<br>\n'.join(lines) + '</p>')
        return out

    def env_block(self, name, body):
        body = self.strip_env_args(name, body)
        if name in LIST_ENVS:
            return self.list_html(name, body)
        if name == 'minipage':
            return ['<div class="cv-col">'] + self.blocks(body) + ['</div>']
        if name in ('center', 'flushleft', 'flushright', 'quote', 'quotation'):
            return self.blocks(body)
        self.note('environment:' + name)
        return self.blocks(body)

    def blocks(self, s):
        out = []
        for ch in self.split_chunks(s):
            if ch[0] == 'text':
                out += self.paragraphs(ch[1])
            else:
                out += self.env_block(ch[1], ch[2])
        return out

    def split_items(self, body):
        """Split a list body at depth-0 \\item. Return (preamble, [(label, text)])."""
        pat = re.compile(r'\\(begin|end)\{[A-Za-z]+\*?\}|\\item(?![A-Za-z])(?:[ \t]*\[([^\]\n]*)\])?')
        depth = 0
        cuts = []
        for m in pat.finditer(body):
            t = m.group(0)
            if t.startswith('\\begin'):
                depth += 1
            elif t.startswith('\\end'):
                depth -= 1
            elif depth == 0:
                cuts.append((m.start(), m.end(), m.group(2)))
        if not cuts:
            return body, []
        pre = body[:cuts[0][0]]
        items = []
        for k, (a, b, label) in enumerate(cuts):
            end = cuts[k + 1][0] if k + 1 < len(cuts) else len(body)
            items.append((label, body[b:end]))
        return pre, items

    def split_outdent(self, seg):
        """Find a depth-0 negative \\hspace (outdented heading inside a list)."""
        pat = re.compile(r'\\(begin|end)\{[A-Za-z]+\*?\}|\\hspace\*?\s*\{\s*-')
        depth = 0
        for m in pat.finditer(seg):
            t = m.group(0)
            if t.startswith('\\begin'):
                depth += 1
            elif t.startswith('\\end'):
                depth -= 1
            elif depth == 0:
                return seg[:m.start()], seg[m.start():]
        return seg, ''

    def render_item(self, seg, label, is_desc):
        parts = []
        if is_desc and label:
            seg = '\\textbf{%s}' % label + ' ' + seg
        for ch in self.split_chunks(seg):
            if ch[0] == 'text':
                lines = self.inline_lines(ch[1])
                if lines:
                    txt = '<br>\n'.join(lines)
                    parts.append(txt if not parts else '<p>' + txt + '</p>')
            else:
                parts += self.env_block(ch[1], ch[2])
        if not parts:
            return []
        return ['<li>' + '\n'.join(parts) + '</li>']

    def list_html(self, name, body):
        tag = 'ol' if name == 'enumerate' else 'ul'
        pre, items = self.split_items(body)
        out = self.paragraphs(pre) if pre.strip() else []
        count = 0
        is_open = False
        for label, seg in items:
            main, rest = self.split_outdent(seg)
            li = self.render_item(main, label, name == 'description')
            if li:
                if not is_open:
                    out.append('<ol start="%d">' % (count + 1) if tag == 'ol' and count else '<%s>' % tag)
                    is_open = True
                out += li
                count += 1
            if rest.strip():
                heading = self.blocks(rest)
                if heading:
                    if is_open:
                        out.append('</%s>' % tag)
                        is_open = False
                    out += heading
        if is_open:
            out.append('</%s>' % tag)
        return out

    # ------------------------------------------------------------ sections
    def title_case(self, t):
        t = t.strip()
        t = re.sub(r'([A-Za-z]+)-([A-Za-z]+)',
                   lambda m: (m.group(1) + m.group(2))
                   if (m.group(2).lower() in SUFFIX_FRAGMENTS
                       or (m.group(1) + m.group(2)).lower() in self.vocab)
                   else m.group(0), t)
        toks = re.split(r'(\s+)', t.lower())
        words = [x for x in toks if x.strip()]
        last = len(words) - 1
        wi = 0
        res = []
        for tok in toks:
            if not tok.strip():
                res.append(tok)
                continue
            parts = re.split(r'([/\-])', tok)
            for k, p in enumerate(parts):
                if not p or p in '/-':
                    continue
                core = re.sub(r'[^a-z]', '', p)
                keep_small = core in SMALL_WORDS and wi != 0 and wi != last and k == 0
                if not keep_small:
                    p = re.sub(r'[a-z]', lambda mm: mm.group(0).upper(), p, count=1)
                parts[k] = p
            res.append(''.join(parts))
            wi += 1
        return ''.join(res)

    def convert(self):
        s = self.body
        out = ['<div class="cv-text">']
        pat = re.compile(r'\\((?:sub)*)section\*?')
        pos = 0
        pending = None  # (level, title)
        stats = []
        while True:
            m = pat.search(s, pos)
            text = s[pos:m.start()] if m else s[pos:]
            blocks = self.blocks(text)
            if pending is not None:
                stats.append((pending, blocks))
            else:
                out += blocks
            if not m:
                break
            raw, j = self.raw_arg(s, m.end())
            lines = self.inline_lines(raw)
            title = html.unescape(re.sub(r'<[^>]*>', '', ' '.join(lines)))
            level = 2 + len(m.group(1)) // 3
            pending = (level, title)
            out.append('\x00%d' % (len(stats)))
            pos = j
        # fill headings
        final = []
        for line in out:
            if line.startswith('\x00'):
                (level, title), blocks = stats[int(line[1:])]
                if level == 2:
                    title = self.title_case(title)
                final.append('<h%d>%s</h%d>' % (level, esc(title), level))
                final += blocks
                self.sections = getattr(self, 'sections', []) + [(title, blocks)]
            else:
                final.append(line)
        final.append('</div>')
        return '\n'.join(l.strip() for l in '\n'.join(final).split('\n') if l.strip()) + '\n'


def main(argv):
    if len(argv) != 3:
        sys.stderr.write(__doc__)
        return 2
    with open(argv[1], encoding='utf-8') as f:
        src = f.read()
    conv = Converter(preprocess(src))
    result = conv.convert()
    with open(argv[2], 'w', encoding='utf-8') as f:
        f.write(result)
    for title, blocks in getattr(conv, 'sections', []):
        n = sum(1 for b in blocks if b.startswith('<li>'))
        sys.stderr.write('%s: %d top-level list lines\n' % (title, n))
    if conv.unknown:
        sys.stderr.write('Unknown macros: %s\n' % ', '.join(
            '%s (x%d)' % (k, v) for k, v in sorted(conv.unknown.items())))
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
