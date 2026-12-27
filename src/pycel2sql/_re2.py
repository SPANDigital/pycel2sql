"""Whether a pattern compiles as RE2.

A CEL pattern is RE2, and the conformance suite asks that a pattern that does
not compile as RE2 be refused on every dialect, whatever its engine (SPEC.md,
"Regular expression safety", rule 9): Go's ``regexp/syntax``, which parses
with the ``syntax.Perl`` flags. Python has no RE2 binding in its standard
library, so ``re2_syntax_error`` is a port of that parser's checks: it reads
the pattern as ``regexp/syntax.Parse`` does and reports the first error it
would report, without building the program. What RE2 does not have is then
refused: a backreference (``\\1``; a single digit after a backslash is no
octal escape), lookaround and atomic groups (``(?=``, ``(?<=``, ``(?>``, ...),
conditionals and comments (``(?(``, ``(?#``), a possessive or doubled
quantifier (``a++``, ``a**``), an escape RE2 does not know (``\\Z``, ``\\G``,
``\\k<n>``, ``\\C``), an unknown Unicode class or POSIX class name, a count
above 1000, and unbalanced parentheses or brackets. A ``[`` in a bracket
expression is a member, as in RE2: ``([a[b]c)]+)+b`` ends its set at the first
``]`` and has an unbalanced ``)``.

The size and nesting limits of the compiled program (``ErrLarge``,
``ErrNestingDepth``) are not checked: the pattern limits of
``_utils._validate_regex_common`` (500 characters, nesting depth 10) and its
nested-quantifier refusal keep a pattern far below them. The Unicode class
names are those of Go 1.27's ``unicode`` package (categories, scripts and
category aliases, matched as ``regexp/syntax`` matches them, ignoring case,
``_``, ``-`` and spaces).
"""

from __future__ import annotations

from dataclasses import dataclass, field

# The canonical names (regexp/syntax canonicalName) \p{...} accepts.
_UNICODE_CLASS_NAMES = frozenset(
    """
    Adlam Ahom Anatolianhieroglyphs Any Arabic Armenian Ascii Assigned Avestan Balinese Bamum
    Bassavah Batak Bengali Beriaerfe Bhaiksuki Bopomofo Brahmi Braille Buginese Buhid C
    Canadianaboriginal Carian Casedletter Caucasianalbanian Cc Cf Chakma Cham Cherokee
    Chorasmian Closepunctuation Cn Cntrl Co Combiningmark Common Connectorpunctuation Control
    Coptic Cs Cuneiform Currencysymbol Cypriot Cyprominoan Cyrillic Dashpunctuation
    Decimalnumber Deseret Devanagari Digit Divesakuru Dogra Duployan Egyptianhieroglyphs Elbasan
    Elymaic Enclosingmark Ethiopic Finalpunctuation Format Garay Georgian Glagolitic Gothic
    Grantha Greek Gujarati Gunjalagondi Gurmukhi Gurungkhema Han Hangul Hanifirohingya Hanunoo
    Hatran Hebrew Hiragana Imperialaramaic Inherited Initialpunctuation Inscriptionalpahlavi
    Inscriptionalparthian Javanese Kaithi Kannada Katakana Kawi Kayahli Kharoshthi
    Khitansmallscript Khmer Khojki Khudawadi Kiratrai L Lao Latin Lc Lepcha Letter Letternumber
    Limbu Lineara Linearb Lineseparator Lisu Ll Lm Lo Lowercaseletter Lt Lu Lycian Lydian M
    Mahajani Makasar Malayalam Mandaic Manichaean Marchen Mark Masaramgondi Mathsymbol Mc Me
    Medefaidrin Meeteimayek Mendekikakui Meroiticcursive Meroitichieroglyphs Miao Mn Modi
    Modifierletter Modifiersymbol Mongolian Mro Multani Myanmar N Nabataean Nagmundari
    Nandinagari Nd Newa Newtailue Nko Nl No Nonspacingmark Number Nushu Nyiakengpuachuehmong
    Ogham Olchiki Oldhungarian Olditalic Oldnortharabian Oldpermic Oldpersian Oldsogdian
    Oldsoutharabian Oldturkic Olduyghur Olonal Openpunctuation Oriya Osage Osmanya Other
    Otherletter Othernumber Otherpunctuation Othersymbol P Pahawhhmong Palmyrene
    Paragraphseparator Paucinhau Pc Pd Pe Pf Phagspa Phoenician Pi Po Privateuse Ps
    Psalterpahlavi Punct Punctuation Rejang Runic S Samaritan Saurashtra Sc Separator Sharada
    Shavian Siddham Sidetic Signwriting Sinhala Sk Sm So Sogdian Sorasompeng Soyombo
    Spaceseparator Spacingmark Sundanese Sunuwar Surrogate Sylotinagri Symbol Syriac Tagalog
    Tagbanwa Taile Taitham Taiviet Taiyo Takri Tamil Tangsa Tangut Telugu Thaana Thai Tibetan
    Tifinagh Tirhuta Titlecaseletter Todhri Tolongsiki Toto Tulutigalari Ugaritic Unassigned
    Uppercaseletter Vai Vithkuqi Wancho Warangciti Yezidi Yi Z Zanabazarsquare Zl Zp Zs
    """.split()
)

_POSIX_CLASSES = frozenset(
    f"[:{neg}{name}:]"
    for neg in ("", "^")
    for name in (
        "alnum", "alpha", "ascii", "blank", "cntrl", "digit", "graph",
        "lower", "print", "punct", "space", "upper", "word", "xdigit",
    )
)

_PERL_CLASSES = frozenset({"\\d", "\\D", "\\s", "\\S", "\\w", "\\W"})

_OCTAL = "01234567"
_MAX_RUNE = 0x10FFFF
_MAX_REPEAT = 1000


class _SyntaxError(Exception):
    """A pattern that regexp/syntax rejects; the message is its error code."""


@dataclass
class _Node:
    """An item of the parse stack: an expression, or the pseudo-operator
    ( or |. Only what the checks read is kept: a counted repetition's
    bounds and the expressions under a node."""

    op: str  # "lparen", "vbar", "atom", "group", "star", "plus", "quest", "repeat"
    min: int = 0
    max: int = 0
    subs: list[_Node] = field(default_factory=list)

    @property
    def pseudo(self) -> bool:
        return self.op in ("lparen", "vbar")


def _repeat_is_valid(node: _Node, n: int) -> bool:
    """regexp/syntax repeatIsValid: nested counted repetitions multiply to no
    more than 1000."""
    if node.op == "repeat":
        m = node.max
        if m == 0:
            return True
        if m < 0:
            m = node.min
        if m > n:
            return False
        if m > 0:
            n //= m
    return all(_repeat_is_valid(sub, n) for sub in node.subs)


def _canonical_name(name: str) -> str:
    """regexp/syntax canonicalName: the first letter upper case, the rest
    lower case, without ``_``, ``-`` and spaces (ASCII letters only)."""
    out: list[str] = []
    first = True
    for c in name:
        if c in "_- ":
            continue
        if first:
            first = False
            if "a" <= c <= "z":
                c = c.upper()
        elif "A" <= c <= "Z":
            c = c.lower()
        out.append(c)
    return "".join(out)


def _unhex(c: str) -> int:
    if "0" <= c <= "9":
        return ord(c) - ord("0")
    if "a" <= c <= "f":
        return ord(c) - ord("a") + 10
    if "A" <= c <= "F":
        return ord(c) - ord("A") + 10
    return -1


def _is_ascii_alnum(c: str) -> bool:
    return "0" <= c <= "9" or "A" <= c <= "Z" or "a" <= c <= "z"


class _Parser:
    def __init__(self, pattern: str) -> None:
        self.s = pattern
        self.n = len(pattern)
        self.stack: list[_Node] = []

    # --- escapes and classes ---

    def parse_escape(self, i: int) -> tuple[int, int]:
        """The code point of the escape at ``s[i]`` (a backslash) and the
        offset after it (regexp/syntax parseEscape)."""
        s, n = self.s, self.n
        t = i + 1
        if t >= n:
            raise _SyntaxError("trailing backslash at end of expression")
        c = s[t]
        t += 1
        if c in "1234567":
            # A single non-zero digit is a backreference, not supported.
            if t >= n or s[t] not in _OCTAL:
                raise _SyntaxError(f"invalid escape sequence: {s[i:t]}")
        if c in _OCTAL:
            r = ord(c) - ord("0")
            for _ in range(2):
                if t >= n or s[t] not in _OCTAL:
                    break
                r = r * 8 + ord(s[t]) - ord("0")
                t += 1
            return r, t
        if c == "x":
            if t < n:
                c = s[t]
                t += 1
                if c == "{":
                    nhex = 0
                    r = 0
                    while True:
                        if t >= n:
                            raise _SyntaxError(f"invalid escape sequence: {s[i:t]}")
                        c = s[t]
                        t += 1
                        if c == "}":
                            break
                        v = _unhex(c)
                        if v < 0:
                            raise _SyntaxError(f"invalid escape sequence: {s[i:t]}")
                        r = r * 16 + v
                        if r > _MAX_RUNE:
                            raise _SyntaxError(f"invalid escape sequence: {s[i:t]}")
                        nhex += 1
                    if nhex == 0:
                        raise _SyntaxError(f"invalid escape sequence: {s[i:t]}")
                    return r, t
                x = _unhex(c)
                y = -1
                if t < n:
                    y = _unhex(s[t])
                    t += 1
                if x >= 0 and y >= 0:
                    return x * 16 + y, t
            raise _SyntaxError(f"invalid escape sequence: {s[i:t]}")
        if c in "afnrtv":
            return ord({"a": "\a", "f": "\f", "n": "\n", "r": "\r", "t": "\t", "v": "\v"}[c]), t
        if ord(c) < 0x80 and not _is_ascii_alnum(c):
            # An escaped punctuation character is itself.
            return ord(c), t
        raise _SyntaxError(f"invalid escape sequence: {s[i:t]}")

    def parse_unicode_class(self, i: int) -> int | None:
        """The offset after the ``\\p`` or ``\\P`` class at ``s[i]``, or None
        if there is none there (regexp/syntax parseUnicodeClass)."""
        s, n = self.s, self.n
        if n - i < 2 or s[i] != "\\" or s[i + 1] not in "pP":
            return None
        t = i + 2
        if t < n and s[t] == "{":
            end = s.find("}", i)
            if end < 0:
                raise _SyntaxError(f"invalid character class range: {s[i:]}")
            name, rest = s[i + 3 : end], end + 1
        else:
            name = s[t : t + 1]
            rest = min(t + 1, n)
        seq = s[i:rest]
        if name.startswith("^"):
            name = name[1:]
        if _canonical_name(name) not in _UNICODE_CLASS_NAMES:
            raise _SyntaxError(f"invalid character class range: {seq}")
        return rest

    def parse_class_char(self, i: int, start: int) -> tuple[int, int]:
        if i >= self.n:
            raise _SyntaxError(f"missing closing ]: {self.s[start:]}")
        if self.s[i] == "\\":
            return self.parse_escape(i)
        return ord(self.s[i]), i + 1

    def parse_class(self, start: int) -> int:
        """The offset after the bracket expression at ``s[start]``
        (regexp/syntax parseClass, Perl mode: ``-`` is a member anywhere)."""
        s, n = self.s, self.n
        i = start + 1
        if i < n and s[i] == "^":
            i += 1
        first = True
        while i >= n or s[i] != "]" or first:
            first = False
            if n - i > 2 and s[i] == "[" and s[i + 1] == ":":
                end = s.find(":]", i + 2)
                if end >= 0:
                    name = s[i : end + 2]
                    if name not in _POSIX_CLASSES:
                        raise _SyntaxError(f"invalid character class range: {name}")
                    i = end + 2
                    continue
            rest = self.parse_unicode_class(i)
            if rest is not None:
                i = rest
                continue
            if s[i : i + 2] in _PERL_CLASSES:
                i += 2
                continue
            range_start = i
            lo, i = self.parse_class_char(i, start)
            if n - i >= 2 and s[i] == "-" and s[i + 1] != "]":
                hi, i = self.parse_class_char(i + 1, start)
                if hi < lo:
                    raise _SyntaxError(
                        f"invalid character class range: {s[range_start:i]}"
                    )
        return i + 1

    # --- groups and repetition ---

    def parse_perl_flags(self, i: int) -> int:
        """A group that opens with ``(?`` (regexp/syntax parsePerlFlags):
        a named group, or flags and then ``)`` or ``:``."""
        s, n = self.s, self.n
        t = s[i:]
        starts_with_p = len(t) > 4 and t[2] == "P" and t[3] == "<"
        starts_with_name = len(t) > 3 and t[2] == "<"
        if starts_with_p or starts_with_name:
            name_start = 4 if starts_with_p else 3
            end = t.find(">")
            if end < 0:
                raise _SyntaxError(f"invalid named capture: {t}")
            name = t[name_start:end]
            if not name or not all(c == "_" or _is_ascii_alnum(c) for c in name):
                raise _SyntaxError(f"invalid named capture: {t[: end + 1]}")
            self.stack.append(_Node("lparen"))
            return i + end + 1
        j = i + 2
        negated = False
        saw_flag = False
        while j < n:
            c = s[j]
            j += 1
            if c in "imsU":
                saw_flag = True
            elif c == "-":
                if negated:
                    break
                negated = True
                saw_flag = False
            elif c in ":)":
                if negated and not saw_flag:
                    break
                if c == ":":
                    self.stack.append(_Node("lparen"))
                return j
            else:
                break
        raise _SyntaxError(f"invalid or unsupported Perl syntax: {s[i:j]}")

    def repeat(self, op: str, lo: int, hi: int, before: int, after: int, last_repeat: bool) -> int:
        """Apply a repetition to the expression on top of the stack
        (regexp/syntax repeat); the offset after it, a non-greedy ``?``
        included."""
        if after < self.n and self.s[after] == "?":
            after += 1
        if last_repeat:
            # Perl does not stack repetitions: a** is an error, and a++ is
            # possessive, which RE2 does not have.
            raise _SyntaxError(f"invalid nested repetition operator: {self.s[before:after]}")
        if not self.stack or self.stack[-1].pseudo:
            raise _SyntaxError(f"missing argument to repetition operator: {self.s[before:after]}")
        node = _Node(op, lo, hi, [self.stack[-1]])
        self.stack[-1] = node
        if op == "repeat" and (lo >= 2 or hi >= 2) and not _repeat_is_valid(node, _MAX_REPEAT):
            raise _SyntaxError(f"invalid repeat count: {self.s[before:after]}")
        return after

    def parse_int(self, i: int) -> tuple[int, int] | None:
        s, n = self.s, self.n
        if i >= n or not "0" <= s[i] <= "9":
            return None
        if n - i >= 2 and s[i] == "0" and "0" <= s[i + 1] <= "9":
            return None  # a leading zero
        j = i
        while j < n and "0" <= s[j] <= "9":
            j += 1
        value = 0
        for c in s[i:j]:
            if value >= 100_000_000:
                value = -1
                break
            value = value * 10 + ord(c) - ord("0")
        return value, j

    def parse_repeat(self, i: int) -> tuple[int, int, int] | None:
        """``{n}``, ``{n,}`` or ``{n,m}`` at ``s[i]``: (min, max, offset after),
        max -1 for no maximum; None if it is no count, and so a literal ``{``."""
        s, n = self.s, self.n
        parsed = self.parse_int(i + 1)
        if parsed is None:
            return None
        lo, j = parsed
        if j >= n:
            return None
        if s[j] != ",":
            hi = lo
        else:
            j += 1
            if j >= n:
                return None
            if s[j] == "}":
                hi = -1
            else:
                parsed = self.parse_int(j)
                if parsed is None:
                    return None
                hi, j = parsed
                if hi < 0:
                    lo = -1
        if j >= n or s[j] != "}":
            return None
        return lo, hi, j + 1

    def close_group(self) -> None:
        items: list[_Node] = []
        while self.stack and self.stack[-1].op != "lparen":
            items.append(self.stack.pop())
        if not self.stack:
            raise _SyntaxError(f"unexpected ): {self.s}")
        self.stack.pop()
        self.stack.append(_Node("group", subs=[x for x in items if not x.pseudo]))

    def parse(self) -> None:
        s, n = self.s, self.n
        i = 0
        last_repeat = False
        while i < n:
            repeat = False
            c = s[i]
            if c == "(":
                if i + 1 < n and s[i + 1] == "?":
                    i = self.parse_perl_flags(i)
                else:
                    self.stack.append(_Node("lparen"))
                    i += 1
            elif c == "|":
                self.stack.append(_Node("vbar"))
                i += 1
            elif c == ")":
                self.close_group()
                i += 1
            elif c == "[":
                i = self.parse_class(i)
                self.stack.append(_Node("atom"))
            elif c in "*+?":
                op = {"*": "star", "+": "plus", "?": "quest"}[c]
                i = self.repeat(op, 0, 0, i, i + 1, last_repeat)
                repeat = True
            elif c == "{":
                counted = self.parse_repeat(i)
                if counted is None:
                    self.stack.append(_Node("atom"))
                    i += 1
                else:
                    lo, hi, after = counted
                    if lo < 0 or lo > _MAX_REPEAT or hi > _MAX_REPEAT or (hi >= 0 and lo > hi):
                        raise _SyntaxError(f"invalid repeat count: {s[i:after]}")
                    i = self.repeat("repeat", lo, hi, i, after, last_repeat)
                    repeat = True
            elif c == "\\":
                i = self.parse_backslash(i)
            else:
                self.stack.append(_Node("atom"))
                i += 1
            last_repeat = repeat
        if any(node.op == "lparen" for node in self.stack):
            raise _SyntaxError(f"missing closing ): {s}")

    def parse_backslash(self, i: int) -> int:
        s, n = self.s, self.n
        if i + 1 < n:
            nxt = s[i + 1]
            if nxt in "AbBz":
                self.stack.append(_Node("atom"))
                return i + 2
            if nxt == "C":
                raise _SyntaxError("invalid escape sequence: \\C")
            if nxt == "Q":
                end = s.find("\\E", i + 2)
                literal = s[i + 2 :] if end < 0 else s[i + 2 : end]
                self.stack.extend(_Node("atom") for _ in literal)
                return n if end < 0 else end + 2
        rest = self.parse_unicode_class(i)
        if rest is not None:
            self.stack.append(_Node("atom"))
            return rest
        if s[i : i + 2] in _PERL_CLASSES:
            self.stack.append(_Node("atom"))
            return i + 2
        _, rest = self.parse_escape(i)
        self.stack.append(_Node("atom"))
        return rest


def re2_syntax_error(pattern: str) -> str | None:
    """The error Go's regexp/syntax reports for ``pattern`` parsed with the
    Perl flags (RE2's syntax), or None if it compiles."""
    try:
        _Parser(pattern).parse()
    except _SyntaxError as e:
        return str(e)
    return None
