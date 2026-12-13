# E13: columns on a msgspec.Struct

Recorded by `experiments/e13_typed_columns.py` on 2026-12-12.

## Question

Can a msgspec.Struct model give a typed expression on the class attribute and the value on the
instance attribute, honestly to pyright and mypy, at no cost to msgspec? And what do the
checkers see for the target spelling: `Key[UUID]`, `Stat[str]`, `Ref[Host] | None`, class
keywords, `db.get`, `db.all`, `db.set`?

## Method

The prototype (`interfaces/orm/orm_proto/model.py`) declares each marker twice. At run time `Key[T]`, `Stat[T]`, `Col[T]`, `Indexed[T]` and `Ref[M]` are `Annotated[T, marker]`, which msgspec decodes as T. Under `TYPE_CHECKING` each is a generic descriptor class whose `__get__` is overloaded: on the class it returns `Column[T]` (or `KeyColumn[T]`), on an instance `T`; `__set__` takes `T`. `Column[T]` types its comparison operators by T and returns `Where`; `Table.where` takes a `Where`, so a comparison a checker resolves to `bool` is refused there. The bases carry `dataclass_transform(kw_only_default=True)` and a metaclass that takes the policy keywords.

Probe files (below) were checked with pyright 1.1.414 (`--pythonpath` the project interpreter) and mypy 2.4.1 (compiled: yes) (`--strict-equality`). At run time, each operation was timed with `timeit`, best of 5 runs of 200,000.

## Environment

| Item | Value |
|---|---|
| CPU | Apple M2 Pro (10 cores) |
| OS | Darwin 27.2.0 (arm64) |
| Storage | local disk |
| Python | 3.14.6 |
| SQLite (stdlib sqlite3) | 3.53.1 |
| DuckDB | 2.0.1 |
| DuckDB sqlite extension | ce0987fda4 |
| SQLite (bundled in the DuckDB sqlite extension) | 3.38.1 |

## Results: what the checkers see

| Case | Code | pyright |  | mypy |  |
|---|---|---|---|---|---|
| class-attr-marked | `reveal_type(Task.status)` | `Column[str]` |  | `Column[str]` |  |
| instance-attr-marked | `reveal_type(task.status)` | `str` |  | `str` |  |
| class-attr-key | `reveal_type(Task.id)` | `KeyColumn[UUID]` |  | `KeyColumn[UUID]` |  |
| class-attr-ref | `reveal_type(Task.host)` | `Column[Any]` |  | `Column[Any]` |  |
| instance-attr-ref | `reveal_type(task.host)` | `Any` |  | `Any` |  |
| class-attr-unmarked | `reveal_type(Task.note)` | `str \| None` |  | `str \| None` |  |
| condition | `reveal_type(Task.status == 'failed')` | `Where` |  | `Where` |  |
| query-rows | `reveal_type(db.all(Task.where(Task.status == 'failed').newest(100)))` | `list[Task]` |  | `list[Task]` |  |
| get | `reveal_type(db.get(Task, key))` | `Task \| None` |  | `Task \| None` |  |
| query-into | `reveal_type(db.all(Task.where(Task.id.since('2h')).group(Task.status).agg(n=count(), mean=avg(Task.duration)).into(StatusStats)))` | `list[StatusStats]` |  | `list[StatusStats]` |  |
| set | `reveal_type(db.set(Task, key, status='completed'))` | `Task \| None` |  | `Task \| None` |  |
| page | `reveal_type(db.all(Task.where(Task.owner == "ada").page(Page(size=20))))` | `list[Task]` |  | `list[Task]` |  |

## Results: mistakes and forms

pyright handled 18 of 23 as expected, mypy 16.

| Case | Code | pyright |  | mypy |  |
|---|---|---|---|---|---|
| wrong-type-eq | `Task.where(Task.status == 3)` | error: Argument of type "bool" cannot be assigned to parameter "condition" of type "Where \| None" in function "where" | caught | error: Argument 1 to "where" of "Table" has incompatible type "bool"; expected "Where \| None"  [arg-type] | caught |
| wrong-type-lt | `Task.where(Task.duration > 'x')` | error: Operator ">" not supported for types "Column[float \| None]" and "Literal['x']" | caught | error: Unsupported operand types for > ("Column[float \| None]" and "str")  [operator] | caught |
| misspelled-class | `Task.where(Task.staus == 'x')` | error: Cannot access attribute "staus" for class "type[Task]" | caught | error: "type[Task]" has no attribute "staus"  [attr-defined] | caught |
| misspelled-instance | `task.staus` | error: Cannot access attribute "staus" for class "Task" | caught | error: "Task" has no attribute "staus"; maybe "status"?  [attr-defined] | caught |
| instance-assign-wrong | `task.status = 3` | error: Cannot assign to attribute "status" for class "Task" | caught | error: Incompatible types in assignment (expression has type "int", variable has type "str")  [assignment] | caught |
| construct-missing | `Task(owner='ada')` | error: Argument missing for parameter "status" | caught | error: Missing named argument "status" for "Task"  [call-arg] | caught |
| construct-wrong | `Task(owner='ada', status='q', duration='slow')` | error: Argument of type "Literal['slow']" cannot be assigned to parameter "duration" of type "float \| None" in functi | caught | error: Argument "duration" to "Task" has incompatible type "str"; expected "float \| None"  [arg-type] | caught |
| construct-ok | `Task(owner='ada', status='queued')` | no error | accepted | no error | accepted |
| set-kwargs-misspelled | `db.set(Task, key, staus='done')` | no error | **missed** | no error | **missed** |
| set-kwargs-wrong-type | `db.set(Task, key, status=3)` | no error | **missed** | no error | **missed** |
| set-typed-wrong-type | `db.set(Task, key, Task.status.to(3))` | error: Argument of type "Literal[3]" cannot be assigned to parameter "value" of type "str" in function "to" | caught | error: Argument 1 to "to" of "Column" has incompatible type "int"; expected "str"  [arg-type] | caught |
| set-typed-ok | `db.set(Task, key, Task.status.to('done'))` | no error | accepted | no error | accepted |
| avg-of-text | `avg(Task.owner)` | error: Argument of type "Column[str]" cannot be assigned to parameter "column" of type "Column[int] \| Column[float] \| | caught | error: Argument 1 to "avg" has incompatible type "Column[str]"; expected "Column[int] \| Column[float] \| Column[int \|  | caught |
| avg-of-unmarked | `avg(Task.note)` | error: Argument of type "str \| None" cannot be assigned to parameter "column" of type "Column[int] \| Column[float] \|  | caught | error: Argument 1 to "avg" has incompatible type "str \| None"; expected "Column[int] \| Column[float] \| Column[int \| N | caught |
| and-instead-of-amp | `Task.where(Task.status == 'a' and Task.owner == 'b')` | no error | **missed** | no error | **missed** |
| since-number | `Task.id.since(5)` | error: Argument of type "Literal[5]" cannot be assigned to parameter "ago" of type "timedelta \| str \| datetime" in fu | caught | error: Argument 1 to "since" of "KeyColumn" has incompatible type "int"; expected "timedelta \| str \| datetime"  [arg- | caught |
| class-keyword-typo | `class Bad(Hyper, rotat='@hourly'):` | error: Argument of type "Literal['@hourly']" cannot be assigned to parameter of type "*_StructOptions" in function "_ | caught | no error | **missed** |
| ref-none-default | `class Bad2(Hyper, rotate="@daily"):` | no error | accepted | no error | accepted |
| marked-none-default | `class Bad3(Hyper, rotate="@daily"):` | error: Type "None" is not assignable to declared type "Col[int \| None]" | **refused** | error: Incompatible types in assignment (expression has type "None", variable has type "Col[int \| None]")  [assignmen | **refused** |
| target-key-redeclared | see `target.py` | error: "id" overrides a field of the same name but is missing a default value | **refused** | no error | accepted |
| target-ref-none-default | see `target.py` | no error | accepted | no error | accepted |
| target-construct-without-id | see `target.py` | no error | accepted | error: Missing named argument "id" for "Task"  [call-arg] | **refused** |
| target-ref-condition | see `target.py` | no error | accepted | error: Argument 1 to "where" of "Table" has incompatible type "Where \| bool"; expected "Where \| None"  [arg-type] | **refused** |

## Results: run time

| Model | row.status | row.status = … | Model.status | Model.__struct_fields__ | construct | encode one | decode one | encode 1k rows | decode 1k rows |
|---|---|---|---|---|---|---|---|---|---|
| plain Struct | 6.7 ns | 19.2 ns | 13.4 ns | 13.8 ns | 159 ns | 191 ns | 289 ns | 7.86 M rows/s | 3.64 M rows/s |
| prototype model | 6.7 ns | 19.1 ns | 155.0 ns | 206.6 ns | 163 ns | 197 ns | 298 ns | 7.83 M rows/s | 3.56 M rows/s |
| replaced descriptors | 76.1 ns | 154.0 ns | 35.9 ns | 13.9 ns | 159 ns | 190 ns | 291 ns | 7.99 M rows/s | 3.63 M rows/s |

| Class keywords | Result |
|---|---|
| msgspec.Struct, a class keyword | TypeError: StructMeta.__new__() got an unexpected keyword argument 'rotate' |
| a StructMeta subclass that takes the keywords (the prototype) | accepted: policy {'rotate': '@hourly', 'grace': '0s'} |
| kw_only inherited by a subclass | no: Required field 'b' cannot follow optional fields. Either reorder the struct fields, or set `kw_only=True` in the struct definition. |

## Reading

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

## Probe files

```python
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


def cases(db: Store, key: UUID, task: Task) -> None:
    reveal_type(Task.status)  # case: class-attr-marked
    reveal_type(task.status)  # case: instance-attr-marked
    reveal_type(Task.id)  # case: class-attr-key
    reveal_type(Task.host)  # case: class-attr-ref
    reveal_type(task.host)  # case: instance-attr-ref
    reveal_type(Task.note)  # case: class-attr-unmarked
    reveal_type(Task.status == 'failed')  # case: condition
    reveal_type(db.all(Task.where(Task.status == 'failed').newest(100)))  # case: query-rows
    reveal_type(db.get(Task, key))  # case: get
    reveal_type(db.all(Task.where(Task.id.since('2h')).group(Task.status).agg(n=count(), mean=avg(Task.duration)).into(StatusStats)))  # case: query-into
    reveal_type(db.set(Task, key, status='completed'))  # case: set
    reveal_type(db.all(Task.where(Task.owner == "ada").page(Page(size=20))))  # case: page
    Task.where(Task.status == 3)  # case: wrong-type-eq
    Task.where(Task.duration > 'x')  # case: wrong-type-lt
    Task.where(Task.staus == 'x')  # case: misspelled-class
    task.staus  # case: misspelled-instance
    task.status = 3  # case: instance-assign-wrong
    Task(owner='ada')  # case: construct-missing
    Task(owner='ada', status='q', duration='slow')  # case: construct-wrong
    Task(owner='ada', status='queued')  # case: construct-ok
    db.set(Task, key, staus='done')  # case: set-kwargs-misspelled
    db.set(Task, key, status=3)  # case: set-kwargs-wrong-type
    db.set(Task, key, Task.status.to(3))  # case: set-typed-wrong-type
    db.set(Task, key, Task.status.to('done'))  # case: set-typed-ok
    avg(Task.owner)  # case: avg-of-text
    avg(Task.note)  # case: avg-of-unmarked
    Task.where(Task.status == 'a' and Task.owner == 'b')  # case: and-instead-of-amp
    Task.id.since(5)  # case: since-number
    class Bad(Hyper, rotat='@hourly'):  # case: class-keyword-typo
        x: Stat[str]
    class Bad2(Hyper, rotate="@daily"):  # case: ref-none-default
        h: Ref[Host] | None = None
    class Bad3(Hyper, rotate="@daily"):  # case: marked-none-default
        d: Col[int | None] = None

# target.py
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
```
