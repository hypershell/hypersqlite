# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

# Prototype, not the API: the ORM exploration round (interfaces/orm/README.md).

"""Litestar glue: a handler names what it needs by type, and the request supplies it.

    @get('/tasks')
    async def search(db: Scoped[Store], f: Filter[Task], page: Page[Task]) -> list[Task]:
        return await db.all(Task.where(f).page(page))

    app = Litestar([search], plugins=[Service(store, secret=..., scope=by_owner)])

- `Scoped[Store]`: the awaitable store narrowed by the conditions `scope(claims)` returns for
  the request's verified JWT (`Task.owner == claims.sub`). Reads, get, set, insert and the
  hatch all run under it; a write that would leave it raises ScopeError, answered with 403.
- `Filter[Task]`: a condition from the query string: `col=v` (repeated: IN) on the model's Stat
  and indexed columns, and `since=` (a CmdKit length of time like `2h`, or an ISO datetime) on
  a hyper model's key. Any other key, or a value the column cannot hold, is a 400. No filter
  is None, which `Task.where(None)` reads as every row (in scope).
- `Page[Task]`: a uuid7 cursor, `?after=<uuid>&size=N` (1 <= N <= MAX_PAGE), validated by
  Litestar itself because the provider declares them as its own parameters.
- `Claims`: the verified token (litestar.security.jwt.Token), for a handler that needs `sub`.

How it is wired (Litestar 2.25 resolves dependencies by parameter name, not by type): each
marker is `Annotated[T, Dependency(skip_validation=True), mark]` at run time. Service is an
init plugin; on app init it reads every handler's annotations and registers, under that
parameter's name and on that handler only, a provider built for the mark (so Filter knows its
model and which query keys belong to Page). To a type checker each marker is a type alias of
the value it holds: `Scoped[Store]` is Store, `Filter[Task]` is `Where | None`.
"""

import typing
import uuid
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Annotated, Any

from cmdkit.types import TimeDelta
from litestar import Request, Response
from litestar.config.app import AppConfig
from litestar.connection import ASGIConnection
from litestar.di import Provide
from litestar.handlers import HTTPRouteHandler
from litestar.params import Dependency, Parameter
from litestar.plugins import InitPluginProtocol
from litestar.security.jwt import JWTAuth, Token

from hypersqlite.ids import id_floor
from orm_proto import query
from orm_proto.expr import Where
from orm_proto.model import ColumnInfo, info_of
from orm_proto.store import AsyncStore, ScopeError, Store

__all__ = ['Scoped', 'Filter', 'Page', 'Claims', 'Service', 'FilterError', 'parse_filter']

MAX_PAGE = 500
PAGE_KEYS = frozenset({'after', 'size'})


class FilterError(TypeError):
    """A query string the filter grammar refuses: answered with 400."""


# ---------------------------------------------------------------- the markers


@dataclass(frozen=True, slots=True)
class _Mark:
    kind: str  # 'scoped', 'filter', 'page', 'claims'
    model: type | None = None  # Filter's and Page's model; Scoped's store type


_DI = Dependency(skip_validation=True)

if TYPE_CHECKING:
    type Scoped[S] = S
    type Filter[M] = Where | None
    type Page[M] = query.Page
    type Claims = Token

else:

    class Scoped:
        def __class_getitem__(cls, item: Any) -> Any:
            return Annotated[item, _DI, _Mark('scoped', item)]

    class Filter:
        def __class_getitem__(cls, model: Any) -> Any:
            info_of(model)  # a model, or TypeError now
            return Annotated[Where | None, _DI, _Mark('filter', model)]

    class Page:
        def __class_getitem__(cls, model: Any) -> Any:
            if not info_of(model).hyper:
                raise TypeError(f'Page[{model.__name__}]: a uuid7 cursor needs a Hyper model')
            return Annotated[query.Page, _DI, _Mark('page', model)]

    Claims = Annotated[Token, _DI, _Mark('claims')]


def _mark_of(hint: Any) -> _Mark | None:
    if typing.get_origin(hint) is not Annotated:
        return None
    return next((m for m in hint.__metadata__ if isinstance(m, _Mark)), None)


# ---------------------------------------------------------------- the filter grammar


def filterable(model: type) -> dict[str, ColumnInfo]:
    """The columns a query string may name: Stat and indexed, never the key."""
    return {
        name: col
        for name, col in info_of(model).columns.items()
        if (col.stats or col.indexed) and not col.key
    }


PARSERS: dict[type, Callable[[str], Any]] = {
    str: str,
    int: int,
    float: float,
    uuid.UUID: uuid.UUID,
    datetime: datetime.fromisoformat,
}


def _value(col: ColumnInfo, text: str) -> Any:
    parse = PARSERS.get(col.python)
    if parse is None:
        raise FilterError(f'{col.name}: a {col.python.__name__} column cannot be filtered here')
    try:
        return parse(text)
    except ValueError:
        raise FilterError(f'{col.name}={text!r}: not a {col.python.__name__}') from None


def _when(text: str, now: datetime) -> timedelta | datetime:
    try:
        found: timedelta | datetime = TimeDelta(text)
    except OverflowError:
        raise FilterError(f'since={text!r}: out of range') from None
    except ValueError:
        try:
            found = datetime.fromisoformat(text)
        except ValueError:
            raise FilterError(
                f'since={text!r}: a length of time (90s, 15m, 2h, 3d) or an ISO datetime'
            ) from None
        if found.tzinfo is None:
            found = found.replace(tzinfo=UTC)
    try:
        id_floor(now - found if isinstance(found, timedelta) else found)
    except ValueError, OverflowError:
        raise FilterError(f'since={text!r}: out of range') from None
    return found


def parse_filter(
    model: type,
    items: Iterable[tuple[str, str]],
    *,
    reserved: Iterable[str] = (),
    now: datetime | None = None,
) -> Where | None:
    """A condition from query-string pairs, or None. Every key is a filter or reserved."""
    info = info_of(model)
    allowed = filterable(model)
    skip = frozenset(reserved)
    grouped: dict[str, list[str]] = {}
    for key, value in items:
        if key not in skip and value != '':
            grouped.setdefault(key, []).append(value)
    parts: list[Where] = []
    for key, values in grouped.items():
        if key == 'since' and info.hyper:
            if len(values) > 1:
                raise FilterError('since= once')
            when = _when(values[0], now or datetime.now(UTC))
            parts.append(info.expressions[info.key].since(when))  # type: ignore[attr-defined]
            continue
        col = allowed.get(key)
        if col is None:
            names = ', '.join([*allowed, *(['since'] if info.hyper else [])])
            raise FilterError(f'{key!r} is not a filter on {model.__name__} (filters: {names})')
        typed = [_value(col, v) for v in values]
        expr = info.expressions[key]
        try:
            parts.append(expr == typed[0] if len(typed) == 1 else expr.isin(typed))
        except TypeError as error:  # the expression's own type check
            raise FilterError(str(error)) from None
    if not parts:
        return None
    out = parts[0]
    for part in parts[1:]:
        out = out & part
    return out


# ---------------------------------------------------------------- the plugin


async def _page(
    after: uuid.UUID | None = None,
    size: Annotated[int, Parameter(ge=1, le=MAX_PAGE)] = 50,
) -> query.Page:
    return query.Page(after=after, size=size)


async def _claims(request: Request[Any, Token, Any]) -> Token:
    return request.auth


def _scope_error(request: Request[Any, Any, Any], error: ScopeError) -> Response[Any]:
    return Response({'status_code': 403, 'detail': str(error)}, status_code=403)


def _filter_error(request: Request[Any, Any, Any], error: FilterError) -> Response[Any]:
    return Response({'status_code': 400, 'detail': str(error)}, status_code=400)


class Service(InitPluginProtocol):
    """JWT auth, the scope from its claims, and providers for the markers. One per app."""

    def __init__(
        self,
        store: Store,
        *,
        secret: str,
        scope: Callable[[Token], Sequence[Where]],
        algorithm: str = 'HS256',
        exclude: Sequence[str] = ('/schema',),
    ) -> None:
        self.store = store
        self.scope = scope
        self.auth = JWTAuth[Token, Token](
            retrieve_user_handler=self._user,
            token_secret=secret,
            algorithm=algorithm,
            require_claims=['exp', 'sub'],
            exclude=list(exclude),
        )

    @staticmethod
    async def _user(token: Token, connection: ASGIConnection[Any, Any, Any, Any]) -> Token | None:
        return token if token.sub else None

    def token(self, sub: str, *, expires: timedelta = timedelta(minutes=15)) -> str:
        """A signed token for `sub`, as a login route would issue it."""
        return self.auth.create_token(identifier=sub, token_expiration=expires)

    # -- providers

    def scoped(self, claims: Token) -> AsyncStore:
        return self.store.aio.scoped(*self.scope(claims))

    def scoped_sync(self, claims: Token) -> Store:
        return self.store.scoped(*self.scope(claims))

    def _provider(self, mark: _Mark, handler: HTTPRouteHandler, marks: dict[str, _Mark]) -> Any:
        match mark.kind:
            case 'scoped' if mark.model is Store:  # Scoped[orm_proto.Store]: the sync face

                async def scoped_sync(request: Request[Any, Token, Any]) -> Store:
                    return self.scoped_sync(request.auth)

                return scoped_sync
            case 'scoped':

                async def scoped(request: Request[Any, Token, Any]) -> AsyncStore:
                    return self.scoped(request.auth)

                return scoped
            case 'page':
                return _page
            case 'claims':
                return _claims
            case 'filter':
                model = mark.model
                assert model is not None
                reserved = (
                    set(PAGE_KEYS) if any(m.kind == 'page' for m in marks.values()) else set()
                )
                reserved |= {
                    name
                    for name in typing.get_type_hints(handler.fn).keys() - marks.keys()
                    if name not in ('return', 'request', 'data')
                }
                clock = self.store.engine.clock

                async def where(request: Request[Any, Token, Any]) -> Where | None:
                    return parse_filter(
                        model, request.query_params.multi_items(), reserved=reserved, now=clock()
                    )

                return where
        raise TypeError(f'unknown marker {mark.kind!r}')

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        app_config = self.auth.on_app_init(app_config)
        app_config.exception_handlers = {
            **app_config.exception_handlers,
            ScopeError: _scope_error,
            FilterError: _filter_error,
        }
        for handler in _handlers(app_config.route_handlers):
            hints = typing.get_type_hints(handler.fn, include_extras=True)
            marks = {name: m for name, hint in hints.items() if (m := _mark_of(hint))}
            if not marks:
                continue
            deps = dict(handler.dependencies or {})
            for name, mark in marks.items():
                deps[name] = Provide(self._provider(mark, handler, marks))
            handler.dependencies = deps
        return app_config


def _handlers(items: Iterable[Any]) -> Iterable[HTTPRouteHandler]:
    """Route handlers given to the app directly (routers and controllers: not in this round)."""
    for item in items:
        if isinstance(item, HTTPRouteHandler):
            yield item
        else:
            raise TypeError(f'Service handles route handlers given directly, not {item!r}')
