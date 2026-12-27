# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0


"""Models: a msgspec.Struct subclass is the table (STRICT), the row and the wire type.

    class Host(Table):                       # ordinary: lives in index.db
        name: Key[str]
        rack: str

    class Task(Hyper, rotate='@hourly'):     # hyper: chunked by its uuid7 key, `id`
        owner: Stat[str]                     # bounds tracked, prunes chunks
        status: Stat[str, Indexed]           # bounds and an index
        job: Mapped[UUID]                    # indexed, and mapped: a lookup reads its chunks
        host: Ref[Host | None] = NULL        # holds a Host key; what a join follows
        duration: Col[float | None] = NULL

Markers are annotations msgspec decodes as the underlying type (`Annotated[T, marker]` at run
time). To a type checker each marker is a descriptor: the class attribute is a typed expression
(`Task.status` is `Column[str]`) and the instance attribute is the value (`task.status` is
`str`). An unmarked field is stored and decoded the same and is an expression at run time too,
but a checker sees its value type on the class, so a column used in a query is marked (E13).

Class keywords carry policy in CmdKit's string forms: `rotate='@hourly'` or `rotate='64M'`,
`grace='60s'`, `columnar_after='2h'`, `offload_after='90d'` or `'24 chunks'` (which chunks
`offload` may take), `id_tolerance='5m'`, `map_rotate='64M'` (the rotation of the maps the table
keeps); `table='name'` overrides the table name (default: the class name, lower case).
"""

from __future__ import annotations

import types
import typing
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    Self,
    TypedDict,
    Unpack,
    dataclass_transform,
    overload,
)

import msgspec

from hypersqlite.expr import Column, KeyColumn, Where
from hypersqlite.maps import MAP_PREFIX

if TYPE_CHECKING:
    from hypersqlite.query import Query

__all__ = [
    'Table',
    'Hyper',
    'Key',
    'Stat',
    'Col',
    'Indexed',
    'Mapped',
    'Ref',
    'MINT',
    'NULL',
    'default',
    'ColumnInfo',
    'ModelInfo',
    'info_of',
]

# A key the library has not minted yet: the nil UUID, typed Any so `id: Key[UUID] = MINT` checks.
MINT: Any = uuid.UUID(int=0)
# A NULL default for a marked column, typed Any: a checker refuses `= None` on a descriptor type.
NULL: Any = None


def default(value: Any) -> Any:
    """Any other default for a marked column: `args: Col[str] = default('')`. Typed Any, for the
    same reason as NULL: a checker reads `= ''` as assigning a str to the descriptor."""
    return value


SQL_TYPES: dict[type, str] = {
    uuid.UUID: 'BLOB',
    str: 'TEXT',
    int: 'INTEGER',
    float: 'REAL',
    bytes: 'BLOB',
    datetime: 'TEXT',
    bool: 'INTEGER',  # stored as 0 or 1, read back as False or True
}
POLICY_KEYWORDS = (
    'table', 'rotate', 'grace', 'columnar_after', 'offload_after', 'id_tolerance', 'map_rotate',
)  # fmt: skip
MAP_TYPES = (uuid.UUID, str, int, bytes)  # the types a Mapped column may hold


# ---------------------------------------------------------------- markers at run time


class _Marker:
    __slots__ = ()


class _KeyMark(_Marker):
    __slots__ = ()


class _StatMark(_Marker):
    __slots__ = ()


class _ColMark(_Marker):
    __slots__ = ()


class _IndexMark(_Marker):
    __slots__ = ()


class _MapMark(_Marker):
    __slots__ = ()


@dataclass(frozen=True, slots=True)
class _RefMark(_Marker):
    target: type


KEY, STAT, COL, INDEX, MAP = _KeyMark(), _StatMark(), _ColMark(), _IndexMark(), _MapMark()


def _flags(params: tuple[Any, ...]) -> list[_Marker]:
    out: list[_Marker] = []
    for flag in params:
        if flag is Indexed:
            out.append(INDEX)
        elif flag is Mapped:
            out += [INDEX, MAP]
        else:
            raise TypeError(f'unknown column flag {flag!r} (only Indexed or Mapped)')
    return out


if TYPE_CHECKING:

    class _Field[T]:
        @overload
        def __get__(self, obj: None, owner: Any) -> Column[T]: ...
        @overload
        def __get__(self, obj: object, owner: Any) -> T: ...
        def __get__(self, obj: object, owner: Any) -> Column[T] | T: ...
        def __set__(self, obj: object, value: T) -> None: ...

    class Key[T]:
        """The primary key. On a Hyper it is the uuid7 `id`, minted by the library."""

        @overload
        def __get__(self, obj: None, owner: Any) -> KeyColumn[T]: ...
        @overload
        def __get__(self, obj: object, owner: Any) -> T: ...
        def __get__(self, obj: object, owner: Any) -> KeyColumn[T] | T: ...
        def __set__(self, obj: object, value: T) -> None: ...

    class Stat[T, *F](_Field[T]):
        """A column whose bounds sealed chunks record, so conditions on it prune chunks."""

    class Col[T, *F](_Field[T]):
        """A column, marked so a checker types its class attribute as an expression."""

    class Indexed[T](_Field[T]):
        """A column with an index in every chunk, without bounds. Also a flag: Stat[T, Indexed]."""

    class Mapped[T](_Field[T]):
        """A hyper table's column indexed in every chunk, as Indexed, and mapped: the library
        keeps, for each value, the sealed chunks that hold it, so a read of rows with this column
        equal to one value reads only those chunks and the ones the map cannot vouch for. For a
        value whose rows are spread over the table's time, such as a stable id with one row per
        version. Also a flag: Stat[T, Mapped]."""

    class Ref[M](_Field[Any]):
        """The key of an ordinary table's row; a join follows it. Ref[Host | None] may be NULL.

        A checker cannot name the type of Host's key from Host, so the value is Any to it.
        """

else:

    class Key:
        def __class_getitem__(cls, item: Any) -> Any:
            return Annotated[item, KEY]

    class Stat:
        def __class_getitem__(cls, item: Any) -> Any:
            item, *flags = item if isinstance(item, tuple) else (item,)
            return Annotated[item, STAT, *_flags(tuple(flags))]

    class Col:
        def __class_getitem__(cls, item: Any) -> Any:
            item, *flags = item if isinstance(item, tuple) else (item,)
            return Annotated[item, COL, *_flags(tuple(flags))]

    class Indexed:
        def __class_getitem__(cls, item: Any) -> Any:
            return Annotated[item, INDEX]

    class Mapped:
        def __class_getitem__(cls, item: Any) -> Any:
            return Annotated[item, INDEX, MAP]

    class Ref:
        def __class_getitem__(cls, item: Any) -> Any:
            targets = [arg for arg in typing.get_args(item) if arg is not type(None)] or [item]
            nullable = type(None) in typing.get_args(item)
            (target,) = targets
            key = info_of(target).key_info
            marked = Annotated[key.python, _RefMark(target)]
            return marked | None if nullable else marked


# ---------------------------------------------------------------- metadata


@dataclass(eq=False)
class ColumnInfo:
    model: type
    name: str
    python: type  # the stored value's type, without None
    nullable: bool
    key: bool = False
    stats: bool = False
    indexed: bool = False
    mapped: bool = False
    ref: type | None = None
    has_default: bool = False

    @property
    def qualname(self) -> str:
        return f'{self.model.__name__}.{self.name}'

    @property
    def sql_type(self) -> str:
        return SQL_TYPES[self.python]

    def ddl(self) -> str:
        parts = [f'"{self.name}"', self.sql_type]
        if self.key:
            parts.append('PRIMARY KEY')
        elif not self.nullable:
            parts.append('NOT NULL')
        return ' '.join(parts)


@dataclass(eq=False)
class ModelInfo:
    model: type
    table: str
    hyper: bool
    columns: dict[str, ColumnInfo]
    policy: dict[str, Any] = field(default_factory=dict)
    expressions: dict[str, Column[Any]] = field(default_factory=dict)

    @property
    def key_info(self) -> ColumnInfo:
        keys = [c for c in self.columns.values() if c.key]
        if len(keys) != 1:
            raise TypeError(f'{self.model.__name__} needs exactly one Key[...] column')
        return keys[0]

    @property
    def key(self) -> str:
        return self.key_info.name

    @property
    def minted(self) -> bool:
        """Whether the library mints the key: a UUID key whose default is MINT (every Hyper
        model's `id`, and an ordinary table's `id: Key[UUID] = MINT`)."""
        key = self.key_info
        if key.python is not uuid.UUID or not key.has_default:
            return False
        fields = self.model.__struct_fields__  # type: ignore[attr-defined]
        given = self.model.__struct_defaults__  # type: ignore[attr-defined]
        i = fields.index(key.name) - (len(fields) - len(given))
        return i >= 0 and given[i] == MINT

    @property
    def stats(self) -> list[str]:
        return [c.name for c in self.columns.values() if c.stats and not c.key]

    @property
    def mapped(self) -> list[str]:
        """The columns the library keeps a map for."""
        return [c.name for c in self.columns.values() if c.mapped]

    @property
    def indexes(self) -> list[str]:
        return [c.name for c in self.columns.values() if c.indexed and not c.key]

    def ddl(self) -> list[str]:
        cols = ', '.join(c.ddl() for c in self.columns.values())
        out = [f'CREATE TABLE IF NOT EXISTS "{self.table}" ({cols}) STRICT']
        for name in self.indexes:
            out.append(
                f'CREATE INDEX IF NOT EXISTS "{self.table}_{name}" ON "{self.table}" ("{name}")'
            )
        return out


def _column(model: type, name: str, hint: Any, has_default: bool) -> ColumnInfo:
    nullable = False
    marks: list[Any] = []
    origin = typing.get_origin(hint)
    if origin in (typing.Union, types.UnionType):
        args = [arg for arg in typing.get_args(hint) if arg is not type(None)]
        nullable = len(args) < len(typing.get_args(hint))
        if len(args) != 1:
            raise TypeError(f'{model.__name__}.{name}: one type (or it and None), not {hint!r}')
        hint = args[0]
    if typing.get_origin(hint) is Annotated:
        hint, *marks = typing.get_args(hint)
    origin = typing.get_origin(hint)
    if origin in (typing.Union, types.UnionType):  # Col[int | None]
        args = [arg for arg in typing.get_args(hint) if arg is not type(None)]
        nullable = nullable or len(args) < len(typing.get_args(hint))
        if len(args) != 1:
            raise TypeError(f'{model.__name__}.{name}: one type (or it and None), not {hint!r}')
        hint = args[0]
    if hint not in SQL_TYPES:
        raise TypeError(f'{model.__name__}.{name}: {hint!r} is not a column type')
    ref = next((m.target for m in marks if isinstance(m, _RefMark)), None)
    return ColumnInfo(
        model,
        name,
        hint,
        nullable,
        key=KEY in marks,
        stats=STAT in marks,
        indexed=INDEX in marks,
        mapped=MAP in marks,
        ref=ref,
        has_default=has_default,
    )


def _check_maps(name: str, info: ModelInfo) -> None:
    """Refuse a Mapped column the library cannot keep a map for."""
    for col in info.columns.values():
        if not col.mapped:
            continue
        if not info.hyper:
            raise TypeError(f"{name}.{col.name}: Mapped is for a Hyper model's columns")
        if col.key:
            raise TypeError(f'{name}.{col.name}: the key is not Mapped (its bounds prune)')
        if col.python not in MAP_TYPES:
            known = ', '.join(t.__name__ for t in MAP_TYPES)
            raise TypeError(f'{name}.{col.name}: Mapped holds {known}, not {col.python.__name__}')
    if 'map_rotate' in info.policy and not info.hyper:
        raise TypeError(f'{name}: map_rotate= is for a Hyper model')


def info_of(model: type) -> ModelInfo:
    found = model.__dict__.get('__hsq__')
    if found is None:
        raise TypeError(f'{model!r} is not a model (subclass Table or Hyper)')
    return found


# ---------------------------------------------------------------- the bases


class _StructOptions(TypedDict, total=False):
    """msgspec's own class keywords, spelled out so a checker refuses any other."""

    frozen: bool
    order: bool
    eq: bool
    kw_only: bool
    omit_defaults: bool
    forbid_unknown_fields: bool
    tag: None | bool | str | int
    tag_field: None | str
    rename: Any
    array_like: bool
    gc: bool
    weakref: bool
    dict: bool
    cache_hash: bool


class _ModelMeta(msgspec.StructMeta):
    """Takes the policy keywords, makes every field keyword-only, and reads the columns.

    Class attribute access to a column returns its expression; instance access never comes
    here, so `task.status` stays msgspec's own slot read.
    """

    def __new__(
        mcls,
        name: str,
        bases: tuple[type, ...],
        namespace: dict[str, Any],
        *,
        table: str | None = None,
        rotate: str | int | None = None,
        grace: str | None = None,
        columnar_after: str | None = None,
        offload_after: str | None = None,
        id_tolerance: str | None = None,
        map_rotate: str | int | None = None,
        **struct: Unpack[_StructOptions],
    ) -> _ModelMeta:
        struct.setdefault('kw_only', True)  # msgspec does not inherit it
        cls = super().__new__(mcls, name, bases, namespace, **struct)
        if namespace.get('__abstract__'):
            return cls
        hyper = any(getattr(base, '__hyper__', False) for base in bases)
        if hyper and rotate is None:
            inherited = next((info_of(b).policy for b in bases if '__hsq__' in b.__dict__), {})
            rotate = inherited.get('rotate')
        if hyper and rotate is None:
            raise TypeError(f'{name}: a Hyper model needs rotate= (a size or a schedule)')
        if hyper and map_rotate is None:
            inherited = next((info_of(b).policy for b in bases if '__hsq__' in b.__dict__), {})
            map_rotate = inherited.get('map_rotate')
        hints = typing.get_type_hints(cls, include_extras=True)
        fields, given = cls.__struct_fields__, cls.__struct_defaults__  # type: ignore[attr-defined]
        defaulted = {
            name
            for name, value in zip(fields[len(fields) - len(given) :], given, strict=True)
            if value is not msgspec.NODEFAULT
        }
        columns = {
            field_name: _column(cls, field_name, hints[field_name], field_name in defaulted)
            for field_name in cls.__struct_fields__  # type: ignore[attr-defined]
        }
        policy = {
            key: value
            for key, value in dict(
                rotate=rotate,
                grace=grace,
                columnar_after=columnar_after,
                offload_after=offload_after,
                id_tolerance=id_tolerance,
                map_rotate=map_rotate,
            ).items()
            if value is not None
        }
        info = ModelInfo(cls, table or name.lower(), hyper, columns, policy)
        key = info.key_info
        if hyper and (key.python is not uuid.UUID or key.name != 'id'):
            raise TypeError(f'{name}: a Hyper model is keyed by `id: Key[UUID]`')
        if info.table.startswith(MAP_PREFIX):
            raise TypeError(f"{name}: table names starting {MAP_PREFIX!r} are the library's")
        _check_maps(name, info)
        for col in columns.values():
            expr_type = KeyColumn if col.key and hyper else Column
            info.expressions[col.name] = expr_type(col)
        type.__setattr__(cls, '__hsq__', info)
        return cls

    if not TYPE_CHECKING:  # a checker would read it as 'any class attribute exists'

        def __getattribute__(cls, name: str) -> Any:
            info = type.__getattribute__(cls, '__dict__').get('__hsq__')
            if info is not None:
                found = info.expressions.get(name)
                if found is not None:
                    return found
            return type.__getattribute__(cls, name)


@dataclass_transform(kw_only_default=True, field_specifiers=(msgspec.field,))
class Table(msgspec.Struct, metaclass=_ModelMeta):
    """An ordinary table in index.db. It needs one Key[...] column."""

    __abstract__: ClassVar[bool] = True

    @classmethod
    def where(cls, condition: Where | None = None) -> Query[Self]:
        """A query on this model's rows; no condition: every row."""
        from hypersqlite.query import Query

        return Query(cls).where(condition) if condition is not None else Query(cls)

    @classmethod
    def newest(cls, n: int) -> Query[Self]:
        """The n rows with the newest keys."""
        return cls.where().newest(n)


class Hyper(Table):
    """A hyper table: chunked by its uuid7 key `id`, minted on insert when left as MINT."""

    __abstract__: ClassVar[bool] = True
    __hyper__: ClassVar[bool] = True
    id: Key[uuid.UUID] = MINT
