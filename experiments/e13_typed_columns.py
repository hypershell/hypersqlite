# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E13: columns on a msgspec.Struct, typed so a checker can follow them.

The target spelling (interfaces/orm/) has a model's class attribute be a typed expression and its
instance attribute be the value: `Task.status == 'failed'` is a condition, `task.status` a str.
This experiment checks that form against two type checkers and at run time:

1. Probe files written to a scratch folder use the prototype (`interfaces/orm/orm_proto`) the way
   an application would: the target spelling as written, the closest form that checks, and a
   list of mistakes a checker should catch (a wrong-typed comparison, a misspelled field, ...).
   pyright and mypy run on them; each case records what each checker said.
2. At run time: whether class keywords work on a Struct subclass, what the column machinery
   costs on instance attribute access, construction and class attribute access, and whether
   msgspec's encode and decode rates change. Two ways of giving the class attribute are
   measured: the prototype's (the metaclass answers class attribute access; instances keep
   msgspec's own slots) and replacing each field's slot descriptor with a Python descriptor.

The lambda proxy and a `Task.c` namespace are not measured: they were fallbacks in case the
class-attribute form could not hold.
"""

import json
import os
import re
import subprocess
import sys
import textwrap
import timeit
import uuid
from pathlib import Path

import msgspec
from _common import HERE, md_table, scratch, write_result

ORM = HERE.parent / 'interfaces' / 'orm'
sys.path.insert(0, str(ORM))

from orm_proto.fixture import Task as ProtoTask  # noqa: E402

VENV_BIN = Path(sys.executable).parent
NUMBER = int(os.environ.get('E13_NUMBER', '200000'))

# ---------------------------------------------------------------- probe files

MODELS = """
from typing import Any
from uuid import UUID

import msgspec

from orm_proto import (
    MINT, NULL, Col, Hyper, Indexed, Key, Page, Ref, Stat, Store, Table, avg, count, median,
)


class Host(Table):
    name: Key[str]
    rack: str


class Task(Hyper, rotate='@hourly'):
    owner: Stat[str]
    status: Stat[str, Indexed]
    host: Ref[Host | None] = NULL
    duration: Col[float | None] = NULL
    note: str | None = None


class StatusStats(msgspec.Struct):
    status: str
    n: int
    mean: float | None

"""

# The target spelling as the directive wrote it, definitions only (each line a case).
TARGET = """
from uuid import UUID

from orm_proto import Hyper, Key, Ref, Stat, Table


class Host(Table):
    name: Key[str]
    rack: str


class Task(Hyper, rotate='@hourly'):
    id: Key[UUID]  # case: target-key-redeclared
    owner: Stat[str]
    status: Stat[str]
    host: Ref[Host] | None = None  # case: target-ref-none-default
    duration: float | None = None


Task(owner='ada', status='queued')  # case: target-construct-without-id
Task.where(Task.host == 'n01')  # case: target-ref-condition
"""

# Every target line should be accepted: a checker that refuses one shows where the spelling fails.
TARGET_EXPECT = 'ok'

# (label, code, what a correct checker does: 'error' or 'ok' or 'reveal')
CASES = [
    ('class-attr-marked', 'reveal_type(Task.status)', 'reveal'),
    ('instance-attr-marked', 'reveal_type(task.status)', 'reveal'),
    ('class-attr-key', 'reveal_type(Task.id)', 'reveal'),
    ('class-attr-ref', 'reveal_type(Task.host)', 'reveal'),
    ('instance-attr-ref', 'reveal_type(task.host)', 'reveal'),
    ('class-attr-unmarked', 'reveal_type(Task.note)', 'reveal'),
    ('condition', "reveal_type(Task.status == 'failed')", 'reveal'),
    (
        'query-rows',
        "reveal_type(db.all(Task.where(Task.status == 'failed').newest(100)))",
        'reveal',
    ),
    ('get', 'reveal_type(db.get(Task, key))', 'reveal'),
    (
        'query-into',
        "reveal_type(db.all(Task.where(Task.id.since('2h')).group(Task.status)"
        '.agg(n=count(), mean=avg(Task.duration)).into(StatusStats)))',
        'reveal',
    ),
    ('set', "reveal_type(db.set(Task, key, status='completed'))", 'reveal'),
    ('page', 'reveal_type(db.all(Task.where(Task.owner == "ada").page(Page(size=20))))', 'reveal'),
    ('wrong-type-eq', 'Task.where(Task.status == 3)', 'error'),
    ('wrong-type-lt', "Task.where(Task.duration > 'x')", 'error'),
    ('misspelled-class', "Task.where(Task.staus == 'x')", 'error'),
    ('misspelled-instance', 'task.staus', 'error'),
    ('instance-assign-wrong', 'task.status = 3', 'error'),
    ('construct-missing', "Task(owner='ada')", 'error'),
    ('construct-wrong', "Task(owner='ada', status='q', duration='slow')", 'error'),
    ('construct-ok', "Task(owner='ada', status='queued')", 'ok'),
    ('set-kwargs-misspelled', "db.set(Task, key, staus='done')", 'error'),
    ('set-kwargs-wrong-type', 'db.set(Task, key, status=3)', 'error'),
    ('set-typed-wrong-type', 'db.set(Task, key, Task.status.to(3))', 'error'),
    ('set-typed-ok', "db.set(Task, key, Task.status.to('done'))", 'ok'),
    ('avg-of-text', 'avg(Task.owner)', 'error'),
    ('avg-of-unmarked', 'avg(Task.note)', 'error'),
    ('and-instead-of-amp', "Task.where(Task.status == 'a' and Task.owner == 'b')", 'error'),
    ('since-number', 'Task.id.since(5)', 'error'),
    ('class-keyword-typo', "class Bad(Hyper, rotat='@hourly'):\n    x: Stat[str]", 'error'),
    (
        'ref-none-default',
        'class Bad2(Hyper, rotate="@daily"):\n    h: Ref[Host] | None = None',
        'ok',
    ),
    (
        'marked-none-default',
        'class Bad3(Hyper, rotate="@daily"):\n    d: Col[int | None] = None',
        'ok',
    ),
]


def probe_source() -> str:
    """The models, then every case in a function body, so each name is bound to its type."""
    lines = [textwrap.dedent(MODELS).strip(), '', '']
    lines.append('def cases(db: Store, key: UUID, task: Task) -> None:')
    for label, code, _ in CASES:
        first, *rest = code.split('\n')
        lines.append(f'    {first}  # case: {label}')
        lines.extend(f'    {line}' for line in rest)
    return '\n'.join(lines) + '\n'


def case_lines(text: str) -> dict[int, str]:
    out = {}
    for number, line in enumerate(text.splitlines(), start=1):
        if found := re.search(r'# case: (\S+)', line):
            out[number] = found.group(1)
    return out


def block_of(lines: dict[int, str], line: int) -> str | None:
    """The case a diagnostic belongs to: its line, or the case line above a class body."""
    best = None
    for number in sorted(lines):
        if number <= line:
            best = lines[number]
    return best


def run_pyright(folder: Path, files: list[str]) -> list[tuple[str, int, str, str]]:
    result = subprocess.run(
        [
            str(VENV_BIN / 'pyright'),
            '--outputjson',
            '--pythonpath',
            sys.executable,
            *files,
        ],
        cwd=folder,
        capture_output=True,
        text=True,
        env={**os.environ, 'PYTHONPATH': str(ORM)},
    )
    data = json.loads(result.stdout)
    return [
        (
            Path(d['file']).name,
            d['range']['start']['line'] + 1,
            d['severity'],
            d['message'].split('\n')[0],
        )
        for d in data['generalDiagnostics']
    ]


def run_mypy(folder: Path, files: list[str]) -> list[tuple[str, int, str, str]]:
    result = subprocess.run(
        [
            str(VENV_BIN / 'mypy'),
            '--no-incremental',
            '--no-error-summary',
            '--strict-equality',
            '--show-error-codes',
            '--follow-imports=silent',
            *files,
        ],
        cwd=folder,
        capture_output=True,
        text=True,
        env={**os.environ, 'MYPYPATH': str(ORM)},
    )
    out = []
    for line in result.stdout.splitlines():
        if found := re.match(r'(\S+?\.py):(\d+): (error|note): (.*)', line):
            name, number, severity, message = found.groups()
            if Path(name).name in files:
                out.append((Path(name).name, int(number), severity, message))
    return out


def summarize(
    diagnostics: list[tuple[str, int, str, str]], lines: dict[int, str], file: str
) -> dict[str, list[str]]:
    by_case: dict[str, list[str]] = {}
    for name, number, severity, message in diagnostics:
        if name != file:
            continue
        case = block_of(lines, number)
        if case is None:
            continue
        message = re.sub(r'\b(orm_proto\.[a-z_]+|builtins|uuid|probe|target)\.', '', message)
        tag = 'reveal' if 'Type of' in message or 'Revealed type' in message else severity
        by_case.setdefault(case, []).append(f'{tag}: {message}')
    return by_case


def short(messages: list[str] | None, expect: str) -> str:
    if not messages:
        return 'no error' if expect != 'reveal' else '—'
    shown = []
    for message in messages:
        kind, _, text = message.partition(': ')
        if kind == 'reveal':
            found = re.search(r'(?:is|type is) "(.*)"', text)
            shown.append(f'`{found.group(1) if found else text}`')
        elif kind in ('error', 'note') and 'reveal_type' not in text:
            shown.append(f'{kind}: {text[:110]}')
    return '; '.join(dict.fromkeys(shown)) or 'no error'


def verdict(messages: list[str] | None, expect: str) -> str:
    errors = [m for m in messages or [] if m.startswith('error')]
    if expect == 'error':
        return 'caught' if errors else '**missed**'
    if expect == 'ok':
        return 'accepted' if not errors else '**refused**'
    return ''


def checkers() -> tuple[str, list[list[str]], list[list[str]], dict[str, str]]:
    folder = scratch('e13')
    folder.mkdir(parents=True, exist_ok=True)
    probe = probe_source()
    target = textwrap.dedent(TARGET).strip() + '\n'
    (folder / 'probe.py').write_text(probe)
    (folder / 'target.py').write_text(target)
    files = ['probe.py', 'target.py']
    pyright = run_pyright(folder, files)
    mypy = run_mypy(folder, files)
    versions = {
        'pyright': subprocess.run(
            [str(VENV_BIN / 'pyright'), '--version'], capture_output=True, text=True
        ).stdout.strip(),
        'mypy': subprocess.run(
            [str(VENV_BIN / 'mypy'), '--version'], capture_output=True, text=True
        ).stdout.strip(),
    }
    rows = []
    for file, text, cases in (
        ('probe.py', probe, CASES),
        ('target.py', target, None),
    ):
        lines = case_lines(text)
        py, my = summarize(pyright, lines, file), summarize(mypy, lines, file)
        labels = (
            [(label, code, expect) for label, code, expect in cases]
            if cases
            else [(label, '', TARGET_EXPECT) for label in lines.values()]
        )
        for label, code, expect in labels:
            rows.append(
                [
                    label,
                    f'`{code.splitlines()[0]}`' if code else f'see `{file}`',
                    short(py.get(label), expect),
                    verdict(py.get(label), expect),
                    short(my.get(label), expect),
                    verdict(my.get(label), expect),
                ]
            )
    reveal = [r for r in rows if r[3] == '' and r[5] == '']
    checks = [r for r in rows if r not in reveal]
    return probe + '\n# target.py\n' + target, reveal, checks, versions


# ---------------------------------------------------------------- run time


class Plain(msgspec.Struct, kw_only=True):
    id: uuid.UUID
    owner: str
    status: str
    host: str | None = None
    exit_code: int | None = None
    duration: float | None = None
    args: str = ''


class Replaced(msgspec.Struct, kw_only=True):
    id: uuid.UUID
    owner: str
    status: str
    host: str | None = None
    exit_code: int | None = None
    duration: float | None = None
    args: str = ''


class _Slot:
    """A Python descriptor over a slot: the class attribute is an expression."""

    __slots__ = ('slot', 'expr')

    def __init__(self, slot: object, expr: object) -> None:
        self.slot, self.expr = slot, expr

    def __get__(self, obj: object, owner: object = None) -> object:
        if obj is None:
            return self.expr
        return self.slot.__get__(obj, owner)  # type: ignore[attr-defined]

    def __set__(self, obj: object, value: object) -> None:
        self.slot.__set__(obj, value)  # type: ignore[attr-defined]


for _name in Replaced.__struct_fields__:
    setattr(Replaced, _name, _Slot(Replaced.__dict__[_name], f'<expr {_name}>'))


def per_op(stmt: str, ns: dict) -> float:
    timer = timeit.Timer(stmt, globals=ns)
    return min(timer.repeat(5, NUMBER)) / NUMBER


def rate(stmt: str, ns: dict) -> float:
    """Millions of rows per second for a statement over 1,000 rows."""
    best = min(timeit.Timer(stmt, globals=ns).repeat(5, 200)) / 200
    return 1000 / best / 1e6


def runtime() -> tuple[list[list[str]], list[list[str]]]:
    key = uuid.uuid7()
    values = dict(
        id=key, owner='ada', status='failed', host='n03', exit_code=6, duration=57.9, args='-x'
    )
    kinds = {'plain Struct': Plain, 'prototype model': ProtoTask, 'replaced descriptors': Replaced}
    rows = []
    for label, model in kinds.items():
        row = model(**values)
        ns = {'row': row, 'model': model, 'values': values}
        encoded = msgspec.json.encode(row)
        decoder = msgspec.json.Decoder(model)
        many = [model(**values) for _ in range(1000)]
        blob = msgspec.json.encode(many)
        many_decoder = msgspec.json.Decoder(list[model])
        ns.update(encoded=encoded, decoder=decoder, many=many, blob=blob, md=many_decoder)
        ns['encode'] = msgspec.json.encode
        rows.append(
            [
                label,
                f'{per_op("row.status", ns) * 1e9:.1f} ns',
                f'{per_op("row.status = row.status", ns) * 1e9:.1f} ns',
                f'{per_op("model.status", ns) * 1e9:.1f} ns',
                f'{per_op("model.__struct_fields__", ns) * 1e9:.1f} ns',
                f'{per_op("model(**values)", ns) * 1e9:.0f} ns',
                f'{per_op("encode(row)", ns) * 1e9:.0f} ns',
                f'{per_op("decoder.decode(encoded)", ns) * 1e9:.0f} ns',
                f'{rate("encode(many)", ns):.2f} M rows/s',
                f'{rate("md.decode(blob)", ns):.2f} M rows/s',
            ]
        )
    keywords = []
    try:

        class Direct(msgspec.Struct, rotate='@hourly'):  # type: ignore[call-arg]
            x: int

        keywords.append(['msgspec.Struct, a class keyword', 'accepted'])
    except TypeError as error:
        keywords.append(['msgspec.Struct, a class keyword', f'TypeError: {error}'])
    keywords.append(
        [
            'a StructMeta subclass that takes the keywords (the prototype)',
            f'accepted: policy {ProtoTask.__hsq__.policy}',  # type: ignore[attr-defined]
        ]
    )
    try:

        class Inherit(msgspec.Struct, kw_only=True):
            pass

        class Child(Inherit):
            a: int = 0
            b: str

        keywords.append(['kw_only inherited by a subclass', 'yes'])
    except TypeError as error:
        keywords.append(['kw_only inherited by a subclass', f'no: {error}'])
    return rows, keywords


def main() -> None:
    probe, reveal, checks, versions = checkers()
    timing, keywords = runtime()
    caught = sum(1 for r in checks if 'caught' in r[3] or 'accepted' in r[3])
    caught_mypy = sum(1 for r in checks if 'caught' in r[5] or 'accepted' in r[5])
    sections = [
        (
            'Question',
            QUESTION,
        ),
        (
            'Method',
            'The prototype (`interfaces/orm/orm_proto/model.py`) declares each marker twice. At '
            'run time `Key[T]`, `Stat[T]`, `Col[T]`, `Indexed[T]` and `Ref[M]` are '
            '`Annotated[T, marker]`, which msgspec decodes as T. Under `TYPE_CHECKING` each is a '
            'generic descriptor class whose `__get__` is overloaded: on the class it returns '
            '`Column[T]` (or `KeyColumn[T]`), on an instance `T`; `__set__` takes `T`. '
            '`Column[T]` types its comparison operators by T and returns `Where`; `Table.where` '
            'takes a `Where`, so a comparison a checker resolves to `bool` is refused there. The '
            'bases carry `dataclass_transform(kw_only_default=True)` and a metaclass that takes '
            'the policy keywords.\n\n'
            f'Probe files (below) were checked with {versions["pyright"]} (`--pythonpath` the '
            f'project interpreter) and {versions["mypy"]} (`--strict-equality`). At run time, '
            f'each operation was timed with `timeit`, best of 5 runs of {NUMBER:,}.',
        ),
        (
            'Results: what the checkers see',
            md_table(('Case', 'Code', 'pyright', '', 'mypy', ''), [r[:6] for r in reveal]),
        ),
        (
            'Results: mistakes and forms',
            f'pyright handled {caught} of {len(checks)} as expected, mypy {caught_mypy}.\n\n'
            + md_table(('Case', 'Code', 'pyright', '', 'mypy', ''), checks),
        ),
        (
            'Results: run time',
            md_table(
                (
                    'Model',
                    'row.status',
                    'row.status = …',
                    'Model.status',
                    'Model.__struct_fields__',
                    'construct',
                    'encode one',
                    'decode one',
                    'encode 1k rows',
                    'decode 1k rows',
                ),
                timing,
            )
            + '\n\n'
            + md_table(('Class keywords', 'Result'), keywords),
        ),
        (
            'Reading',
            READING,
        ),
        ('Probe files', '```python\n' + probe.rstrip() + '\n```'),
    ]
    path = write_result(__file__, 'E13: columns on a msgspec.Struct', sections)
    print(path.read_text())


QUESTION = """
Can a msgspec.Struct model give a typed expression on the class attribute and the value on the
instance attribute, honestly to pyright and mypy, at no cost to msgspec? And what do the
checkers see for the target spelling: `Key[UUID]`, `Stat[str]`, `Ref[Host] | None`, class
keywords, `db.get`, `db.all`, `db.set`?
"""

READING = """
**The class-attribute form holds.** With a marker on the field, both checkers type the class
attribute as an expression (`Column[str]`; `KeyColumn[UUID]` on the key) and the instance
attribute as the value (`str`), and both give the results the target spelling needs:
`db.all(...)` is `list[Task]`, `db.get` and `db.set` are `Task | None`, and
`.into(StatusStats)` makes the query's rows `list[StatusStats]`. A wrong-typed equality
(`Task.status == 3`) resolves to `bool`, which `where()` refuses; an ordering comparison
(`Task.duration > 'x'`) is refused at the operator. Both checkers catch a misspelled field on
the class or an instance, a wrong assignment, a missing or wrong constructor argument, `avg` of
a text column, and a number given to `since`. At run time the same mistakes raise TypeError
when the expression is built, before any chunk opens. The fallbacks (a lambda proxy, `Task.c`)
are not needed.

**What neither checker catches:**

- `db.set(Task, key, status=3)` and a misspelled keyword: `**values` is `Any`. The typed form
  `db.set(Task, key, Task.status.to('done'))` is checked by both and reads nearly as well; the
  prototype takes both, and checks the keyword form at run time.
- `and` between two conditions: the checker sees `Where`. At run time `Where.__bool__` raises,
  so it cannot pass silently.
- A class keyword typo (`rotat=`) is caught by pyright (the metaclass spells out msgspec's own
  keywords) but not by mypy.

**Where the target spelling cannot be written as is, and the closest form that checks:**

- `= None` on a marked field is refused by both: the declared type is the descriptor, and None
  is not one. The prototype writes `= NULL` (None, typed Any).
- `host: Ref[Host] | None = None` is accepted as a declaration, but on the class it is
  `Column[Any] | None`, so `Task.host == 'n01'` is `Where | bool`: mypy refuses it in `where()`
  (pyright lets it through). The prototype writes `host: Ref[Host | None] = NULL`.
- `id: Key[UUID]` redeclared without a default is refused by pyright (it overrides the base's
  field with a default) and accepted by mypy, which then refuses `Task(owner=..., status=...)`
  for the missing id. The prototype's `Hyper` base declares `id: Key[UUID] = MINT` (the nil
  UUID, typed Any) and models leave `id` out; the library mints a key for MINT on insert.
- An unmarked field (`note: str | None = None`) is stored, decoded and an expression at run time
  like any other, but a checker sees its value type on the class, so `avg(Task.note)` is
  refused. A column used in a query is marked: `Col[T]` when it needs neither bounds nor an
  index.
- `Ref[Host]` is `Any` on an instance and `Column[Any]` on the class: a checker cannot name the
  type of Host's key from Host. Spelling it (`Ref[Host, str]`) would be honest; the prototype
  keeps `Ref[Host]` and checks the value at run time.
- A Struct subclass takes no class keywords of its own (`rotate=` raises TypeError). A
  `StructMeta` subclass takes them, and must set `kw_only=True` on every class: msgspec does not
  inherit it.

**Run time.** The prototype answers class attribute access in its metaclass, so an instance
keeps msgspec's own slot descriptors: instance reads and writes, construction, encode and decode
run at the plain Struct's rates. The cost is on the class: every class attribute read goes
through a Python `__getattribute__`, about 150 to 200 ns against 14 ns, which only query
building sees. Replacing the slot descriptors with Python descriptors instead makes the class
read cheaper (36 ns) but every instance read about 11 times slower and every write about 8
times; msgspec's encode and decode do not go through descriptors and stay the same either way.
"""

if __name__ == '__main__':
    main()
