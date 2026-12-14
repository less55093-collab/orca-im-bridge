"""Render common Markdown for QQ once, before computing delivery keys or chunks."""

import re

_QUOTE = re.compile(r" {0,3}> ?")
_FENCE = re.compile(r" {0,3}(?:(`{3,})[^`]*|(~{3,})[^~]*)")
_RULE = re.compile(r"([-*_])(?:[ \t]*\1){2,}")
_DIVIDER = re.compile(r":?-+:?")
_SECRET = re.compile(r"密码|口令|密钥|password|token|2fa|secret", re.I)
_PUNCT = "，。！？；（）【】「」、：“”‘’"
_CODE = re.compile(r"(?<!`)(?P<ticks>`+)(?!`)(?P<code>.+?)(?<!`)(?P=ticks)(?!`)")
_CELL_TOKEN = re.compile(_CODE.pattern + r"|\\\||\|")
_LINK = r"(?P<image>!?)\[(?P<label>[^\[\]]*)\]\((?P<target>(?:[^()]|\([^()]*\))*)\)"
_CODE_OR_LINK = re.compile(rf"{_CODE.pattern}|{_LINK}")
_URL_END = re.compile(r"(?P<mark>\*{1,3}|_{1,3}|~~)[.,;:!?]*$")
_FIELD_END = re.compile(r"(?P<mark>\*{1,3}|_{1,3}|~~)[.,;:!?)]*$")

# Slots protect literals during emphasis pairing. After a URL or field value, trailing
# punctuation may close surrounding emphasis but cannot start a new pair.
# Escape both slot characters in the input by giving them their own slots.
_SLOT = re.compile(r"[\x00\x01]")
_INLINE = re.compile(
    rf"{_SLOT.pattern}|\[QQ_FILE:[^\]]*\]"
    rf"|{_CODE.pattern}"
    rf"|{_LINK}"
    rf"""|(?P<url>https?://(?:[^\s<>()"'{_PUNCT}]|\((?:[^\s()]|\([^\s()]*\))*\))+)"""
    r"|(?a:(?<![a-z0-9_.+%-])[a-z0-9_.+%-]+@[a-z0-9.-]+)"
    rf"|(?P<field>(?:{_SECRET.pattern})(?:\*\*|__)?[ \t]*[:：=][ \t]*)"
    # Stop between adjacent spans such as **value**.**notice**.
    rf"(?P<data>(?:(?!!?\[[^\[\]]*\]\()(?!(?<=[*_~])[.,;:!?)]+[*_~])[^\s`{_PUNCT}])+)"
    r"|(?P<dunder>(?<!\w)__[a-z][a-z0-9_]*__(?!\w))",
    re.I,
)
# In prose __word__ can mean emphasis. Prefer Python's spelling for special names.
_DUNDERS = set(dir(object)) | set(dir(type)) | {
    "__main__", "__name__", "__file__", "__all__", "__version__", "__dict__",
    "__enter__", "__exit__", "__call__", "__iter__", "__next__", "__len__",
    "__getitem__", "__setitem__",
}
_MARKS = re.compile(r"\*+|_+|~+")


def _strip_emphasis(text: str) -> str:
    """Pair delimiters in one pass, even on long lines with many unpaired marks."""
    parts = []
    opened = []
    pairs = {}
    parens = []
    track_parens = "\x01" in text and ")" in text
    start = 0
    for match in _MARKS.finditer(text):
        mark = match[0]
        if mark not in {"*", "**", "***", "_", "__", "___", "~~"}:
            continue
        left, right = match.span()
        before = text[left - 1] if left else " "
        after = text[right] if right < len(text) else " "
        # Underscores join Unicode identifiers. Stars can hug Chinese prose.
        if before.isalnum() and after.isalnum():
            if mark[0] == "_" or (mark[0] == "*" and before.isascii() and after.isascii()):
                continue
        fragment = text[start:left]
        if track_parens:
            for bracket in re.finditer(r"[()]", fragment):
                if bracket[0] == "(":
                    parens.append(len(parts))
                elif parens:
                    parens.pop()
        parts.append(fragment)
        start = right
        # A URL just before ')' cannot close emphasis from outside the
        # enclosing parentheses. An opener *inside* them remains eligible.
        if before == "\x01" and after == ")" and parens and (not opened or opened[-1] < parens[-1]):
            parts.append(mark)
            continue
        if not before.isspace() and not (mark[0] == "_" and after.isalnum()):
            # A closing pair takes precedence over unmatched literal markers
            # inside it, e.g. "**cost *2 + *3**". Avoid rescanning the stack.
            pair = pairs.get(mark)
            if pair is not None and pair < len(opened) and parts[opened[pair]] == mark:
                del opened[pair + 1:]
            # A triple opener can close in two steps, in either order.
            if opened and len(parts[opened[-1]]) == 3 and parts[opened[-1]].startswith(mark):
                parts[opened[-1]] = parts[opened[-1]][len(mark):]
                if not parts[opened[-1]]:
                    opened.pop()
                mark = ""
            while opened and mark.startswith(parts[opened[-1]]):
                # In *outer**inner*** the middle pair opens a nested span.
                if len(mark) == 2 and len(parts[opened[-1]]) == 1 and not after.isspace():
                    break
                pos = opened.pop()
                mark = mark[len(parts[pos]):]
                parts[pos] = ""
        if mark and before != "\x01" and not after.isspace() and not (mark[0] == "_" and before.isalnum()):
            if len(mark) == 2:
                pairs[mark] = len(opened)
            opened.append(len(parts))
        parts.append(mark)
    parts.append(text[start:])
    return "".join(parts)


def _render_link(match: re.Match, label: str) -> str:
    target = match["target"]
    if target.lower().startswith(("https://", "http://")):
        if not match["image"] and label and label != target:
            return f"{label}: {target}"
        return label or target
    if match["image"] or target.lower().startswith("file://"):
        return label
    return match[0]


def _sensitive_cell(cell: str) -> str:
    """Render links without interpreting any part of a credential as emphasis."""
    span = _CODE.match(cell)
    if span and span.end() == len(cell):
        return span["code"]
    if "](" not in cell:
        return cell

    def replace(match: re.Match) -> str:
        if match["code"] is not None:
            return match[0]
        label = _inline(match["label"])
        if not match["image"] and _CODE.fullmatch(match["label"]) and match["target"] in (
            "https://" + label, "http://" + label
        ):
            return match["target"]
        return _render_link(match, label)

    return _CODE_OR_LINK.sub(replace, cell)


def _inline(line: str) -> str:
    literals = []

    def protect(match: re.Match) -> str:
        value = match[0]
        suffix = ""
        if match["code"] is not None:
            value = match["code"]
        elif match["target"] is not None:
            value = _render_link(match, _inline(match["label"]))
        elif match["url"]:
            # A matched pair inside a URL belongs to the URL.
            end = _URL_END.search(value)
            if end:
                runs = _MARKS.finditer(value, 0, end.start())
                if sum(run[0] == end["mark"] for run in runs) % 2 == 0:
                    value, suffix = value[:end.start()], end[0]
        elif match["field"]:
            value = match["data"]
            end = _FIELD_END.search(value)
            if end:
                head = value[:end.start()]
                if end["mark"] not in head and (")" not in end[0] or head.count("(") <= head.count(")")):
                    value, suffix = head, end[0]
        elif match["dunder"] and value not in _DUNDERS:
            return value
        literals.append(value)
        slot = "\x01" if match["url"] or match["field"] else "\x00"
        return (match["field"] or "") + slot + suffix

    text = _strip_emphasis(_INLINE.sub(protect, line))
    values = iter(literals)
    return _SLOT.sub(lambda _: next(values), text)


def _unquote(line: str, limit: int | None = None) -> tuple[str, int]:
    """Strip only the surrounding quote levels, never a '>' inside code."""
    pos = depth = 0
    while limit is None or depth < limit:
        prefix = _QUOTE.match(line, pos)
        if not prefix:
            break
        pos = prefix.end()
        depth += 1
    return line[pos:], depth


def _cells(line: str, framed: bool) -> list[str]:
    """Split a possible table row, skipping escaped pipes and inline code."""
    if "|" not in line:
        return []
    line = line.strip()
    cells = []
    pieces = []
    start = 0
    for match in _CELL_TOKEN.finditer(line):
        if match["code"] is not None:
            continue
        pieces.append(line[start:match.start()])
        start = match.end()
        if match[0] == r"\|":
            pieces.append("|")
            continue
        if match.start() or not framed:
            cells.append("".join(pieces).strip())
        pieces.clear()
    if not cells and not (framed and line.startswith("|")):
        return []
    if start < len(line) or pieces:
        pieces.append(line[start:])
        cells.append("".join(pieces).strip())
    return cells


def _table(lines: list[str], start: int, output: list[str]) -> int:
    """Consume a table only when a matching delimiter row follows the header."""
    if start + 1 >= len(lines) or "|" not in lines[start]:
        return start
    title, depth = _unquote(lines[start])
    rule, rule_depth = _unquote(lines[start + 1])
    if depth != rule_depth:
        return start
    framed = title.lstrip().startswith("|")
    divider = _cells(rule, rule.lstrip().startswith("|"))
    if not divider or not all(_DIVIDER.fullmatch(cell) for cell in divider):
        return start
    headers = _cells(title, framed)
    if len(headers) != len(divider):
        return start
    headers = [_inline(cell) for cell in headers]
    index = start + 2
    while index < len(lines):
        line, row_depth = _unquote(lines[index])
        if row_depth != depth:
            break
        row = _cells(line, framed)
        if not row or len(row) > len(headers):
            break
        fields = []
        key = ""
        for column, (header, cell) in enumerate(zip(headers, row)):
            # A credential can be in its own column or in a key/value table.
            if _SECRET.search(header) or _SECRET.search(key):
                value = _sensitive_cell(cell)
            else:
                value = _inline(cell)
            if len(headers) == 2 and column == 0:
                key = value
            if value:
                fields.append(f"{header}：{value}" if header else value)
        if fields:
            output.append("；".join(fields))
        index += 1
    if index == start + 2:
        output.append("；".join(headers))
    return index


def plain_text(text: str) -> str:
    """Keep fenced code verbatim. Only normalize blank lines outside fences."""
    lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    output = []
    index = 0
    while index < len(lines):
        line, depth = _unquote(lines[index])
        opening = _FENCE.fullmatch(line)
        if opening:
            fence = opening[1] or opening[2]
            code = []
            index += 1
            while index < len(lines):
                body, _ = _unquote(lines[index], depth)
                end = body.rstrip(" \t")
                run = end.lstrip(" ")
                if len(end) - len(run) <= 3 and len(run) >= len(fence) and not run.strip(fence[0]):
                    break
                code.append(body)
                index += 1
            if code:
                output.append("\n".join(code))
            index += 1  # Skip the closing fence, if present.
            continue
        after = _table(lines, index, output)
        if after != index:
            index = after
            continue
        index += 1
        line = re.sub(r"^ {0,3}#{1,6}\s+", "", line)
        if _RULE.fullmatch(line.strip()):
            line = ""
        line = re.sub(r"^(\s*)[*+]\s+", r"\1- ", line)
        if not output and not re.match(r"\s*(?:-|\d+[.)])\s", line):
            line = line.lstrip()
        line = _inline(line.rstrip())
        if line.strip():
            output.append(line)
        elif output and output[-1]:
            output.append("")
    if output and not output[-1]:
        output.pop()
    return "\n".join(output)
