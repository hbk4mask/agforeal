"""Generate values that look like a column without copying it."""
import datetime as dt
import decimal
import random
import re
import string
from collections import Counter

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from faker import Faker

from . import config

MAX_CATEGORIES = 20   # a column with more distinct values isn't a category
MIN_REPEATS = 5       # a real value is reused only if it occurs at least this often

# Matched against snake_cased column names, first hit wins.
KINDS = [
    ("email", r"e?_?mail(_(id|address))?|email\w*"),
    ("ip", r"ip|ip_?(v4|v6)?_?(addr(ess)?)?"),
    ("first_name", r"first_?name|given_?name|fname"),
    ("last_name", r"last_?name|sur_?name|family_?name|lname"),
    ("name", r"(full|customer|client|user|contact|person|employee|patient|holder|member|display|middle)?_?name"),
    ("username", r"user_?name|login|handle"),
    ("phone", r"phone\w*|mobile(_(no|num|number))?|cell|msisdn|fax|contact_?(no|num|number)"),
    ("address", r"address\w*|addr\d?|street\w*"),
    ("secret", r"ssn|sin|pan|aadha+r|passport\w*|tax_?id|national_?id|licen[cs]e\w*|dob|date_?of_?birth|birth_?date|"
               r"(credit_?|debit_?)?card(_(no|num|number))?|iban|account(_(no|num|number|id))?|acct\w*|"
               r"password|token|secret|api_?key"),
    ("postcode", r"zip\w*|post(al)?_?code|pin_?code"),
    ("city", r"city|town"),
    ("country", r"country(_?name)?"),
    ("company", r"company\w*|employer|organi[sz]ation(_?name)?"),
    ("uuid", r"uuid|guid"),
]
SENSITIVE = {"email", "ip", "first_name", "last_name", "name", "username", "phone", "address", "secret", "postcode"}
PREFIX = r"(?:(?:home|work|billing|shipping|primary|secondary|customer|user|client|src|source|dest|destination|" \
         r"hashed|raw|alt|old|new|emergency|remote|mailing|residential|contact|cust|person)_)*"
SUFFIX = r"(?:_?\d+)?"


def kind_of(name: str) -> str:
    n = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name)
    n = re.sub(r"\W+", "_", n).strip("_").lower()
    for kind, pat in KINDS:
        if re.fullmatch(f"(?:{PREFIX})(?:{pat}){SUFFIX}", n):
            return kind
    return ""


def is_sensitive(name: str) -> bool:
    return kind_of(name) in SENSITIVE


EMAIL = re.compile(r"[^@\s]+@[^@\s]+\.\w+")
IPV4 = re.compile(r"\d{1,3}(\.\d{1,3}){3}")
HEX = re.compile(r"(?=.*\d)[0-9a-f:-]{12,}|(?=.*\d)[0-9A-F:-]{12,}")
ISO = re.compile(r"\d{4}-\d{2}-\d{2}")


class Generator:
    def __init__(self, seed: int):
        self.np = np.random.default_rng(seed)
        self.py = random.Random(seed)
        self.fake = Faker(config.FAKER_LOCALE)
        self.fake.seed_instance(seed)

    # ---- columns that exist in the source ----

    def like(self, col: pa.Array, name: str, n: int) -> pa.Array:
        """n generated values shaped like col, with the same type and share of nulls."""
        typ = col.type
        vals = col.drop_null()
        if n == 0 or not len(vals):
            return pa.nulls(n, typ)
        nulls = self.np.random(n) < col.null_count / len(col)

        if pa.types.is_struct(typ):
            kids = [self.like(vals.field(i), f.name, n) for i, f in enumerate(typ)]
            return pa.StructArray.from_arrays(kids, fields=list(typ), mask=pa.array(nulls))
        if pa.types.is_list(typ):
            sizes = self.np.choice(np.asarray(pc.list_value_length(vals)), n)
            sizes[nulls] = 0
            items = self.like(vals.flatten(), name, int(sizes.sum()))
            offsets = pa.array(np.concatenate([[0], np.cumsum(sizes)]), pa.int32())
            return pa.ListArray.from_arrays(offsets, items, type=typ, mask=pa.array(nulls))
        if pa.types.is_boolean(typ):
            out = self.np.random(n) < pc.mean(vals).as_py()
        elif (cats := self._categories(vals, name)) is not None:
            keys, weights = cats
            out = [keys[i] for i in self.np.choice(len(keys), n, p=weights)]
        elif pa.types.is_integer(typ) or pa.types.is_floating(typ) or pa.types.is_decimal(typ):
            out = self._numbers(vals, n)
        elif pa.types.is_date(typ) or pa.types.is_timestamp(typ):
            return self._times(vals, n, nulls)
        elif pa.types.is_string(typ) or pa.types.is_large_string(typ):
            out = self._strings(vals.to_pylist(), name, n)
        else:  # maps, binary, time of day: reshape real values one by one
            src = vals.to_pylist()
            out = [self._scramble_any(src[i], name) for i in self.np.integers(0, len(src), n)]
        return pa.array([None if x else v for v, x in zip(out, nulls)], typ)

    def _categories(self, vals, name):
        if is_sensitive(name) or pa.types.is_nested(vals.type) or pa.types.is_floating(vals.type):
            return None
        counts = Counter(vals.to_pylist())
        if len(counts) > MAX_CATEGORIES:
            return None
        common = {k: c for k, c in counts.items() if c >= MIN_REPEATS}
        if not common or any(isinstance(k, str) and (EMAIL.fullmatch(k) or IPV4.fullmatch(k)) for k in common):
            return None
        total = sum(common.values())
        return list(common), [c / total for c in common.values()]

    @staticmethod
    def _unique(vals) -> bool:
        return len(vals) >= 20 and pc.count_distinct(vals).as_py() == len(vals)

    def _draw(self, x: np.ndarray, n: int) -> np.ndarray:
        """Draw from the distribution of x, between the observed points."""
        return np.quantile(x, self.np.random(n))

    def _numbers(self, vals, n):
        typ = vals.type
        if pa.types.is_integer(typ):
            x = np.asarray(vals.to_pylist(), dtype=np.float64)
            if self._unique(vals):  # looks like a key, so don't repeat values
                lo, hi = int(x.min()), int(max(x.max(), x.min() + n * 2))
                hi = min(hi, 2 ** (typ.bit_width - (not pa.types.is_unsigned_integer(typ))) - 1)
                if hi - lo >= n:
                    seen = set()
                    while len(seen) < n:
                        seen.add(self.py.randint(lo, hi))
                    out = list(seen)
                    self.py.shuffle(out)
                    return out
            lo, hi = pc.min(vals).as_py(), pc.max(vals).as_py()
            return [min(max(int(round(v)), lo), hi) for v in self._draw(x, n)]
        x = np.array([float(v) for v in vals.to_pylist()])
        x = x[np.isfinite(x)]
        if not len(x):
            return [None] * n
        out = self._draw(x, n)
        if pa.types.is_decimal(typ):
            q = decimal.Decimal(1).scaleb(-typ.scale)
            return [decimal.Decimal(float(v)).quantize(q, decimal.ROUND_DOWN) for v in out]
        places = max(len(repr(float(v)).partition(".")[2]) if "e" not in repr(float(v)) else 9 for v in x[:200])
        return [round(float(v), min(places, 9)) for v in out]

    def _times(self, vals, n, nulls):
        typ = vals.type
        day = {"s": 86400, "ms": 86400_000, "us": 86400_000_000, "ns": 86400_000_000_000}
        ints = np.asarray(vals.cast(pa.int32() if typ == pa.date32() else pa.int64())).astype(np.int64)
        lo, hi = int(ints.min()), int(ints.max())
        out = lo + (self._draw((ints - lo).astype(np.float64), n)).astype(np.int64)
        if pa.types.is_timestamp(typ):
            for step in (day[typ.unit], day[typ.unit] // 86400):  # keep whole days or whole seconds
                if (ints % step == 0).all():
                    out -= out % step
                    break
        elif typ == pa.date64():
            out -= out % day["ms"]
        out = np.clip(out, lo, hi)
        base = pa.array(out, pa.int32() if typ == pa.date32() else pa.int64(), mask=nulls)
        return base.cast(typ)

    def _strings(self, src, name, n):
        kind = kind_of(name)
        probe = src[:200]
        share = lambda rx: sum(bool(rx.fullmatch(s)) for s in probe) / len(probe)
        if share(EMAIL) > 0.5:
            kind = "email"
        elif share(IPV4) > 0.5:
            kind = "ip"
        elif kind == "ip":
            kind = ""
        if kind in ("email", "ip", "first_name", "last_name", "name", "username", "address", "city",
                    "country", "company"):
            return self.of_kind(kind, n)
        if sum(bool(ISO.match(s)) for s in probe) / len(probe) > 0.9:
            return self._iso_dates(src, n)
        if np.mean([len(s) for s in probe]) > 40 and share(re.compile(r".*\w \w.*", re.S)) > 0.5:
            pool = [self.fake.text(max(20, len(self.py.choice(src)))) for _ in range(min(n, 500))]
            return [self.py.choice(pool) for _ in range(n)]

        # A lead-in shared by every value (CUST-, usr_) is format, not data.
        keep = 0
        if len(set(src)) >= 20 and kind not in SENSITIVE:
            a, b = min(src), max(src)
            while keep < min(len(a), len(b)) and a[keep] == b[keep] and not a[keep].isdigit():
                keep += 1
        unique = len(src) >= 20 and len(set(src)) == len(src)
        out, seen = [], set()
        for _ in range(n):
            for _try in range(20):
                s = self.py.choice(src)
                v = s[:keep] + self.scramble(s[keep:])
                if not unique or v not in seen:
                    break
            seen.add(v)
            out.append(v)
        return out

    def _iso_dates(self, src, n):
        days = []
        for s in src:
            try:
                days.append(dt.date.fromisoformat(s[:10]).toordinal())
            except ValueError:
                pass
        lo, hi = (min(days), max(days)) if days else (738000, 738365)
        out = []
        for _ in range(n):
            tail = self.py.choice(src)[10:]
            m = re.match(r"([T ])\d{2}:\d{2}(:\d{2})?(\.\d+)?", tail)
            if m:
                t = f"{m[1]}{self.py.randint(0, 23):02}:{self.py.randint(0, 59):02}"
                t += f":{self.py.randint(0, 59):02}" if m[2] else ""
                t += "." + "".join(self.py.choices(string.digits, k=len(m[3]) - 1)) if m[3] else ""
                tail = t + tail[m.end():]
            else:
                tail = self.scramble(tail)
            out.append(dt.date.fromordinal(self.py.randint(lo, hi)).isoformat() + tail)
        return out

    def scramble(self, s: str) -> str:
        """Swap every letter and digit for a random one, keeping the pattern."""
        r = self.py
        if HEX.fullmatch(s):
            chars = "0123456789ABCDEF" if s.upper() == s else "0123456789abcdef"
            return "".join(r.choice(chars) if c not in ":-" else c for c in s)
        if m := re.match(r"https?://[^/?#]*", s):
            return "https://example.com" + self.scramble(s[m.end():])
        out = []
        for i, c in enumerate(s):
            if c.isdigit():
                out.append(r.choice("123456789") if i == 0 and c != "0" else r.choice(string.digits))
            elif c.isalpha():
                out.append(r.choice(string.ascii_uppercase if c.isupper() else string.ascii_lowercase))
            else:
                out.append(c)
        return "".join(out)

    def _scramble_any(self, v, name=""):
        r = self.py
        if isinstance(v, bool) or v is None:
            return v if v is None else r.random() < 0.5
        if isinstance(v, str):
            return self._strings([v], name, 1)[0]
        if isinstance(v, bytes):
            return r.randbytes(len(v))
        if isinstance(v, int):
            return int(v * r.uniform(0.5, 1))
        if isinstance(v, float):
            return v * r.uniform(0.5, 1)
        if isinstance(v, decimal.Decimal):
            return (v * decimal.Decimal(r.uniform(0.5, 1))).quantize(v, decimal.ROUND_DOWN)
        if isinstance(v, dt.time):
            return dt.time(r.randint(0, 23), r.randint(0, 59), r.randint(0, 59))
        if isinstance(v, (dt.datetime, dt.date)):
            return v - dt.timedelta(days=r.randint(1, 365))
        if isinstance(v, dt.timedelta):
            return v * r.uniform(0.5, 1)
        if isinstance(v, tuple):  # one map entry
            return (self._scramble_any(v[0]), self._scramble_any(v[1], str(v[0])))
        if isinstance(v, list):
            return [self._scramble_any(x, name) for x in v]
        if isinstance(v, dict):
            return {k: self._scramble_any(x, k) for k, x in v.items()}
        return None

    # ---- columns made from scratch ----

    def of_kind(self, kind: str, n: int) -> list:
        f, r = self.fake, self.py
        if kind in ("email", "username"):
            who = [(re.sub(r"\W", "", f.first_name().lower()) or "user", re.sub(r"\W", "", f.last_name().lower()))
                   for _ in range(min(n, 1000))]
            made = (f"{a}.{b}{r.randint(1, 999999)}" for a, b in (r.choice(who) for _ in range(n)))
            return [m + "@example.com" if kind == "email" else m for m in made]
        if kind == "ip":
            return [f"10.{r.randint(0, 255)}.{r.randint(0, 255)}.{r.randint(1, 254)}" for _ in range(n)]
        if kind == "uuid":
            return [f"{h[:8]}-{h[8:12]}-4{h[13:16]}-a{h[17:20]}-{h[20:]}"
                    for h in (f"{r.getrandbits(128):032x}" for _ in range(n))]
        if kind == "secret":
            return ["".join(r.choices(string.digits, k=12)) for _ in range(n)]
        make = {"first_name": f.first_name, "last_name": f.last_name, "name": f.name, "city": f.city,
                "phone": f.phone_number, "address": lambda: f.address().replace("\n", ", "),
                "country": f.country, "company": f.company, "postcode": f.postcode}.get(kind, f.word)
        pool = [make() for _ in range(min(n, 2000))]
        return pool if n <= 2000 else [r.choice(pool) for _ in range(n)]

    def new(self, name: str, typ: str, n: int) -> pa.Array:
        """A column the source doesn't have, guessed from its name and type."""
        r, today = self.py, dt.date.today()
        if typ == "int64":
            return pa.array(range(1, n + 1) if name.lower().endswith("id") else self.np.integers(1, 1000, n), pa.int64())
        if typ == "float64":
            return pa.array(np.round(self.np.random(n) * 1000, 2))
        if typ == "boolean":
            return pa.array(self.np.random(n) < 0.5)
        if typ == "date":
            return pa.array([today - dt.timedelta(days=r.randint(0, 730)) for _ in range(n)])
        if typ == "timestamp":
            now = dt.datetime.combine(today, dt.time())
            return pa.array([now - dt.timedelta(seconds=r.randint(0, 730 * 86400)) for _ in range(n)],
                            pa.timestamp("us"))
        kind = kind_of(name) or ("uuid" if name.lower().endswith("id") else "")
        return pa.array(self.of_kind(kind, n), pa.string())

    def from_rule(self, text: str, typ: str, n: int) -> pa.Array:
        """Values from "a, b, c" or "low..high"."""
        lo, dots, hi = (p.strip() for p in text.partition(".."))
        if not dots:
            options = [o.strip() for o in text.split(",") if o.strip()]
            if not options:
                raise ValueError("needs at least one value")
            return pa.array([self.py.choice(options) for _ in range(n)], pa.string())
        if re.fullmatch(r"[+-]?\d+", lo) and re.fullmatch(r"[+-]?\d+", hi) and typ != "float64":
            a, b = int(lo), int(hi)
            if a > b or max(abs(a), abs(b)) >= 2 ** 63:
                raise ValueError("needs the smaller number first")
            return pa.array([self.py.randint(a, b) for _ in range(n)], pa.int64())
        try:
            a, b = float(lo), float(hi)
            places = max(2, len(lo.partition(".")[2]), len(hi.partition(".")[2]))
            return pa.array([round(self.py.uniform(a, b), places) for _ in range(n)])
        except ValueError:
            pass
        try:
            a, b = dt.datetime.fromisoformat(lo), dt.datetime.fromisoformat(hi)
            if len(lo) <= 10 and len(hi) <= 10 and typ != "timestamp":
                return pa.array([a.date() + dt.timedelta(days=self.py.randint(0, (b - a).days)) for _ in range(n)])
            secs = int((b - a).total_seconds())
            return pa.array([a + dt.timedelta(seconds=self.py.randint(0, secs)) for _ in range(n)], pa.timestamp("us"))
        except (ValueError, TypeError):
            raise ValueError("needs a list like A, B, C or a range like 18..65 or 2026-01-01..2026-06-30")
