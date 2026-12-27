# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The optional Server (`hypersqlite[server]`): queries and permissions over authenticated HTTP.

    app = Litestar(route_handlers=[my_routes, router(store, roles, auth=auth)])

Not remote SQLite: the wire carries the typed grammar, never SQL. A request's bearer token is
verified (a public key or a JWKS address; a shared secret only in tests) and carries only the
identity: its issuer and subject. The roles that identity holds come from the membership table
in index.db, and the request runs as one of them (`X-Role`, else the default) through
`RoleStore`, with the role's scope, columns, writes and budget.

Generated routes, per model the roles name, for the active role:

- `GET /{table}?col=v&since=2h&after=<key>&size=N`: search, newest first, streamed (200).
- `GET /{table}/{key}`: the row (200), or 404 when it is missing or the scope hides it.
- `POST /{table}`: insert a JSON object, or a list of them (201; 409 when a key is taken).
- `PATCH /{table}/{key}`: set columns from a JSON object (200), or 404.
- `DELETE /{table}/{key}`: delete the row (204), or 404; 403 without the role's delete grant.
- `GET /_schema`: what the active role reads and changes (200).

Rows stream as NDJSON, or MessagePack when the request accepts `application/msgpack`; a search
reads its rows a page at a time and stops when the client goes away. 401: no token, or one that
fails verification (signature, expiry, audience, issuer). 403: no membership, a role not held, a
hidden column, a write the role may not make, a budget. 400: a filter or body the grammar
refuses. Aggregates and anything else belong in the application's own handlers, which get the
same narrowed store from the markers here (`Scoped`, `Filter`, `Page`, `Claims`) through the
`Server` plugin.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
import types
import typing
import uuid
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any

import jwt
import msgspec
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from litestar import Request, Response, Router, get, patch, post
from litestar import delete as delete_route
from litestar.config.app import AppConfig
from litestar.di import Dependency, Provide
from litestar.exceptions import (
    ClientException,
    NotAuthorizedException,
    NotFoundException,
    PermissionDeniedException,
    ValidationException,
)
from litestar.handlers import HTTPRouteHandler
from litestar.params import PathParameter, QueryParameter
from litestar.plugins import InitPluginProtocol
from litestar.response import Stream

from hypersqlite.errors import HyperError, NotExactError, OffloadError, ScopeError
from hypersqlite.expr import Where
from hypersqlite.ids import id_floor
from hypersqlite.model import ColumnInfo, info_of
from hypersqlite.query import Page as QueryPage
from hypersqlite.query import Query
from hypersqlite.roles import Budget, BudgetError, Role, Roles, RoleStore, See, Who

if TYPE_CHECKING:
    from hypersqlite.store import Store

__all__ = [
    'Auth',
    'Budget',
    'BudgetError',
    'Claims',
    'Filter',
    'FilterError',
    'Page',
    'Role',
    'RoleStore',
    'Roles',
    'Scoped',
    'See',
    'Server',
    'Who',
    'make_key',
    'parse_filter',
    'router',
    'sign',
]

PAGE = 500  # rows read at a time while a search streams
MAX_SIZE = 10_000  # the most rows one search returns
MSGPACK = ('application/msgpack', 'application/x-msgpack', 'application/vnd.msgpack')
ROLE_HEADER = 'x-role'


log = logging.getLogger('hypersqlite.server')


class FilterError(ValueError):
    """A query string the filter grammar refuses: answered with 400."""


# ---------------------------------------------------------------- tokens


class Auth:
    """How bearer tokens are verified, and whose they must be.

    Exactly one of `public_key` (PEM text, bytes or a path; Ed25519, RSA or EC), `jwks` (the
    issuer's JWKS address) or `secret` (HS256, for tests only). Every token must carry `sub`,
    `iss` (= `issuer`), `aud` (holding `audience`) and `exp`.
    """

    def __init__(
        self,
        *,
        audience: str,
        issuer: str,
        public_key: str | bytes | Path | None = None,
        jwks: str | None = None,
        secret: str | None = None,
        leeway: float = 0,
    ) -> None:
        if sum(x is not None for x in (public_key, jwks, secret)) != 1:
            raise ValueError('Auth takes exactly one of public_key, jwks or secret')
        self.audience, self.issuer, self.leeway = audience, issuer, leeway
        self._jwks = jwt.PyJWKClient(jwks) if jwks is not None else None
        self._secret = secret
        self._key: Any = None
        if public_key is not None:
            data = _pem(public_key)
            self._key = serialization.load_pem_public_key(data)

    @classmethod
    def own(cls, key: str | Path, *, audience: str, issuer: str) -> Auth:
        """Verify tokens signed with the application's own key (the `token` command's)."""
        private = _private_key(Path(key))
        public = private.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
        return cls(audience=audience, issuer=issuer, public_key=public)

    @classmethod
    def from_environ(cls, prefix: str = 'HYPERSQLITE_SERVER') -> Auth:
        """From `{prefix}_AUDIENCE`, `_ISSUER`, and `_PUBLIC_KEY` (PEM or a path) or `_JWKS`."""
        env = os.environ
        try:
            audience, issuer = env[f'{prefix}_AUDIENCE'], env[f'{prefix}_ISSUER']
        except KeyError as missing:
            raise ValueError(f'no Auth given and {missing.args[0]} is not set') from None
        return cls(
            audience=audience,
            issuer=issuer,
            public_key=env.get(f'{prefix}_PUBLIC_KEY'),
            jwks=env.get(f'{prefix}_JWKS'),
        )

    def verify(self, token: str) -> Who:
        """The identity in a token, or NotAuthorizedException (401)."""
        try:
            if self._secret is not None:
                key: Any = self._secret
                algorithms = ['HS256']
            elif self._jwks is not None:
                key = self._jwks.get_signing_key_from_jwt(token).key
                algorithms = ['EdDSA', 'RS256', 'ES256']
            else:
                key = self._key
                algorithms = ['EdDSA', 'RS256', 'ES256']
            claims = jwt.decode(
                token,
                key,
                algorithms=algorithms,
                audience=self.audience,
                issuer=self.issuer,
                leeway=self.leeway,
                options={'require': ['exp', 'sub', 'iss', 'aud']},
            )
        except (jwt.PyJWTError, TypeError, ValueError) as error:  # a key of the wrong kind too
            raise NotAuthorizedException(f'token refused: {error}') from None
        return Who(iss=claims['iss'], sub=str(claims['sub']), claims=claims)


def _pem(value: str | bytes | Path) -> bytes:
    if isinstance(value, bytes):
        return value
    if isinstance(value, Path) or not value.lstrip().startswith('-----BEGIN'):
        return Path(value).expanduser().read_bytes()
    return value.encode()


def _private_key(path: Path) -> Ed25519PrivateKey:
    key = serialization.load_pem_private_key(path.expanduser().read_bytes(), password=None)
    if not isinstance(key, Ed25519PrivateKey):
        raise ValueError(f'{path}: not an Ed25519 private key')
    return key


def make_key(path: str | Path) -> bool:
    """Write a new Ed25519 private key (PEM, mode 600) unless one is there; True if written."""
    target = Path(path).expanduser()
    if target.exists():
        return False
    target.parent.mkdir(parents=True, exist_ok=True)
    data = Ed25519PrivateKey.generate().private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'wb') as out:
        out.write(data)
    return True


def sign(
    key: str | Path,
    *,
    sub: str,
    issuer: str,
    audience: str,
    ttl: timedelta = timedelta(hours=1),
    now: datetime | None = None,
) -> str:
    """An identity token signed with the application's own key (EdDSA): sub, iss, aud, exp."""
    start = now or datetime.now(UTC)
    claims = {'sub': sub, 'iss': issuer, 'aud': audience, 'iat': start, 'exp': start + ttl}
    return jwt.encode(claims, _private_key(Path(key)), algorithm='EdDSA')


# ---------------------------------------------------------------- who and which role


@dataclass
class Gate:
    """Verifies a request and picks its role: the RoleStore it runs through."""

    store: Store
    roles: Roles
    auth: Auth

    def identify(self, request: Request[Any, Any, Any]) -> Who:
        header = request.headers.get('authorization', '')
        scheme, _, token = header.partition(' ')
        if scheme.lower() != 'bearer' or not token:
            raise NotAuthorizedException('a bearer token is required')
        return self.auth.verify(token.strip())

    async def aview(self, request: Request[Any, Any, Any]) -> RoleStore:
        """The view, verified in a thread: a JWKS fetch or the membership lookup can block."""
        return await asyncio.to_thread(self.view, request)

    def view(self, request: Request[Any, Any, Any]) -> RoleStore:
        found = request.scope.get('hypersqlite.view')
        if isinstance(found, RoleStore):
            return found
        view = self._view(request)
        request.scope['hypersqlite.view'] = view  # type: ignore[typeddict-unknown-key]
        return view

    def _view(self, request: Request[Any, Any, Any]) -> RoleStore:
        who = self.identify(request)
        held = [name for name in self.store.members.of(who.iss, who.sub) if name in self.roles]
        if not held:
            raise PermissionDeniedException(f'{who.sub} holds no role here')
        asked = request.headers.get(ROLE_HEADER)
        if asked:
            if asked not in self.roles:
                raise ValidationException(f'no role {asked!r}')
            if asked not in held:
                raise PermissionDeniedException(f'{who.sub} does not hold the role {asked!r}')
            name = asked
        elif self.roles.default in held:
            name = self.roles.default
        elif len(held) == 1:
            name = held[0]
        else:
            raise ValidationException(f'name a role in X-Role: {", ".join(held)}')
        return RoleStore(self.store, name, self.roles[name], who)


# ---------------------------------------------------------------- the filter grammar


def _bool(text: str) -> bool:
    """A bool in a query string: true or false (any case), 1 or 0."""
    found = {'true': True, '1': True, 'false': False, '0': False}.get(text.lower())
    if found is None:
        raise ValueError(text)
    return found


PARSERS: dict[type, Callable[[str], Any]] = {
    str: str,
    int: int,
    float: float,
    uuid.UUID: uuid.UUID,
    datetime: datetime.fromisoformat,
    bool: _bool,
}


def filterable(view: RoleStore, model: type) -> dict[str, ColumnInfo]:
    """The columns a query string may name: Stat and indexed columns the role reads."""
    info = info_of(model)
    readable = set(view.readable(model))
    return {
        name: col
        for name, col in info.columns.items()
        if (col.stats or col.indexed) and not col.key and name in readable
    }


def _value(col: ColumnInfo, text: str) -> Any:
    parse = PARSERS.get(col.python)
    if parse is None:
        raise FilterError(f'{col.name}: a {col.python.__name__} column cannot be filtered here')
    try:
        return parse(text)
    except ValueError:
        raise FilterError(f'{col.name}={text!r}: not a {col.python.__name__}') from None


def _since(text: str, now: datetime) -> timedelta | datetime:
    from cmdkit.types import TimeDelta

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
    view: RoleStore,
    model: type,
    items: Iterable[tuple[str, str]],
    *,
    reserved: Iterable[str] = (),
    now: datetime | None = None,
) -> Where | None:
    """A condition from query-string pairs, or None: `col=v` (repeated: IN) on a column the
    role reads that has stats or an index, and `since=` on a hyper model's key. Anything else
    is a FilterError, so a hidden column cannot be named."""
    info = info_of(model)
    allowed = filterable(view, model)
    skip = frozenset(reserved)
    grouped: dict[str, list[str]] = {}
    for key, value in items:
        if key not in skip:
            grouped.setdefault(key, []).append(value)
    parts: list[Where] = []
    for key, values in grouped.items():
        if key == 'since' and info.hyper:
            if len(values) > 1:
                raise FilterError('since= once')
            when = _since(values[0], now or datetime.now(UTC))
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
        except TypeError as error:
            raise FilterError(str(error)) from None
    if not parts:
        return None
    out = parts[0]
    for part in parts[1:]:
        out = out & part
    return out


# ---------------------------------------------------------------- encoding

_JSON = msgspec.json.Encoder()
_MSGPACK = msgspec.msgpack.Encoder()


def _packed(request: Request[Any, Any, Any]) -> bool:
    accept = request.headers.get('accept', '')
    return any(kind in accept for kind in MSGPACK)


def _one(request: Request[Any, Any, Any], value: Any, status: int = 200) -> Response[bytes]:
    if _packed(request):
        return Response(_MSGPACK.encode(value), status_code=status, media_type=MSGPACK[0])
    return Response(_JSON.encode(value), status_code=status, media_type='application/json')


def _page_of(query: Query[Any], after: Any, size: int) -> Query[Any]:
    """The rows with keys below `after` (None: from the newest), newest first, `size` of them."""
    info = info_of(query.model)
    if after is not None:
        query = query.where(info.expressions[info.key] < after)
    return query.newest(size)


async def stream_rows(
    view: RoleStore, query: Query[Any], size: int, after: Any, packed: bool
) -> AsyncIterator[bytes]:
    """A search's rows, newest first, read a page at a time: stops when the consumer does."""
    key = info_of(query.model).key
    cursor, left = after, size
    while left > 0:
        step = min(PAGE, left)
        rows = await asyncio.to_thread(view.all, _page_of(query, cursor, step))
        for row in rows:
            yield _MSGPACK.encode(row) if packed else _JSON.encode(row) + b'\n'
        if len(rows) < step:
            return
        left -= len(rows)
        cursor = getattr(rows[-1], key)


# ---------------------------------------------------------------- bodies

_BODIES: dict[tuple[type, str, frozenset[str]], type] = {}


def _body_type(model: type, kind: str, named: frozenset[str]) -> type:
    """A Struct for a request body: the columns the role may name (those it reads, and on POST
    those it may give), without the key on PATCH or on a hyper model's POST (it is minted), each
    optional, unknown fields refused. A column the role cannot see is unknown, as in a search."""
    found = _BODIES.get((model, kind, named))
    if found is None:
        info = info_of(model)
        fields = []
        for name, col in info.columns.items():
            if name not in named or (col.key and (kind == 'patch' or info.hyper)):
                continue
            base: Any = col.python | None if col.nullable else col.python
            fields.append((name, base | msgspec.UnsetType, msgspec.UNSET))
        found = msgspec.defstruct(
            f'{model.__name__}{kind.title()}', fields, kw_only=True, forbid_unknown_fields=True
        )
        _BODIES[(model, kind, named)] = found
    return found


def _given(value: msgspec.Struct) -> dict[str, Any]:
    return {
        name: getattr(value, name)
        for name in value.__struct_fields__
        if getattr(value, name) is not msgspec.UNSET
    }


def _named(view: RoleStore, model: type, kind: str) -> frozenset[str]:
    """The columns a role may name in a body: those it reads, and on POST those it may give."""
    named = set(view.readable(model))
    if kind == 'post':
        named |= {c.info.name for c in view.see(model).insert}
    return frozenset(named)


def _decode(model: type, kind: str, body: bytes, named: frozenset[str]) -> Any:
    kind_type: Any = _body_type(model, kind, named)
    try:
        if kind == 'post' and body.lstrip().startswith(b'['):
            many: Any = msgspec.json.decode(body, type=types.GenericAlias(list, (kind_type,)))
            return [_given(v) for v in many]
        return _given(msgspec.json.decode(body, type=kind_type))
    except msgspec.ValidationError as error:
        raise ValidationException(str(error)) from None
    except msgspec.DecodeError as error:
        raise ValidationException(f'not JSON: {error}') from None


def _key(model: type, text: str) -> Any:
    col = info_of(model).key_info
    parse = PARSERS.get(col.python)
    if parse is None:
        raise ValidationException(f'a {col.python.__name__} key cannot be named in a path')
    try:
        return parse(text)
    except ValueError:
        raise NotFoundException(f'no {model.__name__} {text!r}') from None


# ---------------------------------------------------------------- the routes


def _model_routes(gate: Gate, model: type) -> list[HTTPRouteHandler]:
    info = info_of(model)
    table = info.table
    name = model.__name__.lower()

    @get(f'/{table}', operation_id=f'search_{name}')
    async def search(
        request: Request[Any, Any, Any],
        after: Annotated[str | None, QueryParameter()] = None,
        size: Annotated[int, QueryParameter(ge=1, le=MAX_SIZE)] = 50,
    ) -> Stream:
        view = await gate.aview(request)
        view.see(model)
        where = parse_filter(
            view,
            model,
            request.query_params.multi_items(),
            reserved=('after', 'size'),
            now=gate.store.engine.clock(),
        )
        try:
            cursor = _key(model, after) if after else None
        except NotFoundException:
            raise ValidationException(f'after={after!r}: not a {model.__name__} key') from None
        query = model.where(where)  # type: ignore[attr-defined]
        await asyncio.to_thread(view.plan, _page_of(query, cursor, 1))  # refuse before streaming
        packed = _packed(request)
        media = MSGPACK[0] if packed else 'application/x-ndjson'
        return Stream(stream_rows(view, query, size, cursor, packed), media_type=media)

    @get(f'/{table}/{{key:str}}', operation_id=f'get_{name}')
    async def fetch(
        request: Request[Any, Any, Any], key: Annotated[str, PathParameter()]
    ) -> Response[bytes]:
        view = await gate.aview(request)
        view.see(model)
        row = await asyncio.to_thread(view.get, model, _key(model, key))
        if row is None:
            raise NotFoundException(f'no {model.__name__} {key}')
        return _one(request, row)

    @post(f'/{table}', operation_id=f'insert_{name}')
    async def create(request: Request[Any, Any, Any]) -> Response[bytes]:
        view = await gate.aview(request)
        view.see(model)
        data = _decode(model, 'post', await request.body(), _named(view, model, 'post'))
        call = view.insert_many if isinstance(data, list) else view.insert
        made = await asyncio.to_thread(_refused, call, model, data)
        return _one(request, made, status=201)

    @patch(f'/{table}/{{key:str}}', operation_id=f'set_{name}')
    async def change(
        request: Request[Any, Any, Any], key: Annotated[str, PathParameter()]
    ) -> Response[bytes]:
        view = await gate.aview(request)
        view.see(model)
        values = _decode(model, 'patch', await request.body(), _named(view, model, 'patch'))
        if not values:
            raise ValidationException('name at least one column to set')
        row = await asyncio.to_thread(_refused, view.set, model, _key(model, key), **values)
        if row is None:
            raise NotFoundException(f'no {model.__name__} {key}')
        return _one(request, row)

    @delete_route(f'/{table}/{{key:str}}', operation_id=f'delete_{name}', status_code=204)
    async def remove(request: Request[Any, Any, Any], key: Annotated[str, PathParameter()]) -> None:
        view = await gate.aview(request)
        view._may_delete(model)  # 403 before the key is read
        went = await asyncio.to_thread(view.delete, model, _key(model, key))
        if not went:
            raise NotFoundException(f'no {model.__name__} {key}')

    return [search, fetch, create, change, remove]


def _refused(call: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """A write, with a value the model refuses (a column left out, a bad value) as a 400."""
    try:
        return call(*args, **kwargs)
    except ScopeError:
        raise
    except sqlite3.IntegrityError:
        # a key that is taken. A role whose scope hides rows never chooses a key (roles), so
        # the row is one the caller may read; the detail stays generic all the same
        raise ClientException('conflict: a row with this key exists', status_code=409) from None
    except (TypeError, ValueError) as error:
        raise ValidationException(str(error)) from None


def _scope_error(request: Request[Any, Any, Any], error: ScopeError) -> Response[Any]:
    return Response({'status_code': 403, 'detail': str(error)}, status_code=403)


def _bad_request(request: Request[Any, Any, Any], error: Exception) -> Response[Any]:
    return Response({'status_code': 400, 'detail': str(error)}, status_code=400)


def _away(request: Request[Any, Any, Any], error: HyperError) -> Response[Any]:
    """A read or a write that offloaded chunks stopped. The error names chunks and the target,
    which are the operator's to know: the log has it, the caller a general answer."""
    log.warning('%s %s: %s', request.method, request.url.path, error)
    if isinstance(error, NotExactError):
        detail = 'some of these rows are archived, and cannot be read with this condition'
        return Response({'status_code': 400, 'detail': detail}, status_code=400)
    detail = 'some of these rows are archived: they cannot be read now, or cannot be changed'
    return Response({'status_code': 503, 'detail': detail}, status_code=503)


EXCEPTION_HANDLERS: dict[Any, Any] = {
    ScopeError: _scope_error,
    OffloadError: _away,
    NotExactError: _away,
    FilterError: _bad_request,
}


def router(store: Store, roles: Roles, *, auth: Auth | None = None, path: str = '/') -> Router:
    """The generated routes, verification and roles, as a Litestar router.

    `auth` defaults to `Auth.from_environ()` (HYPERSQLITE_SERVER_AUDIENCE, _ISSUER, and
    _PUBLIC_KEY or _JWKS).
    """
    gate = Gate(store, roles, auth or Auth.from_environ())
    models: list[type] = []
    for name in roles:
        for model in roles[name].models:
            if model not in models:
                models.append(model)

    @get('/_schema', operation_id='schema')
    async def schema(request: Request[Any, Any, Any]) -> Response[bytes]:
        view = await gate.aview(request)
        return _one(request, {'role': view.name, 'models': view.schema()})

    handlers: list[Any] = [schema]
    for model in models:
        handlers += _model_routes(gate, model)
    return Router(path=path, route_handlers=handlers, exception_handlers=EXCEPTION_HANDLERS)


# ---------------------------------------------------------------- the markers, for own handlers


@dataclass(frozen=True, slots=True)
class _Mark:
    kind: str  # 'scoped', 'filter', 'page', 'claims'
    model: type | None = None


_DI = Dependency()  # named: the parameter's name is the dependency's

if TYPE_CHECKING:
    type Scoped[S] = S
    type Filter[M] = Where | None
    type Page = QueryPage
    type Claims = Who

else:

    class Scoped:
        def __class_getitem__(cls, item: Any) -> Any:
            return Annotated[item, _DI, _Mark('scoped', item)]

    class Filter:
        def __class_getitem__(cls, model: Any) -> Any:
            info_of(model)
            return Annotated[Where | None, _DI, _Mark('filter', model)]

    Page = Annotated[QueryPage, _DI, _Mark('page')]
    Claims = Annotated[Who, _DI, _Mark('claims')]


def _mark_of(hint: Any) -> _Mark | None:
    if typing.get_origin(hint) is not Annotated:
        return None
    return next((m for m in hint.__metadata__ if isinstance(m, _Mark)), None)


async def _page(
    after: Annotated[uuid.UUID | None, QueryParameter()] = None,
    size: Annotated[int, QueryParameter(ge=1, le=MAX_SIZE)] = 50,
) -> QueryPage:
    return QueryPage(after=after, size=size)


class Server(InitPluginProtocol):
    """The generated routes (optional) and the markers for an application's own handlers.

        @get('/stats')
        async def stats(db: Scoped[RoleStore], since: Filter[Task]) -> list[dict]:
            return await asyncio.to_thread(db.all, Task.where(since).agg(n=count()))

        app = Litestar([stats], plugins=[Server(store, roles, auth=auth)])

    `Scoped[RoleStore]` is the request's RoleStore (its role and identity), `Filter[M]` a
    condition from the query string in the same grammar as the routes, `Page` a key cursor
    (`after`, `size`), `Claims` the verified identity (Who) of a caller who holds a role.
    """

    def __init__(
        self, store: Store, roles: Roles, *, auth: Auth | None = None, routes: bool = True
    ) -> None:
        self.gate = Gate(store, roles, auth or Auth.from_environ())
        self.routes = routes

    def _provider(self, mark: _Mark, marks: Mapping[str, _Mark]) -> Any:
        gate = self.gate
        match mark.kind:
            case 'scoped':

                async def scoped(request: Request[Any, Any, Any]) -> RoleStore:
                    return await gate.aview(request)

                return scoped
            case 'claims':

                async def claims(request: Request[Any, Any, Any]) -> Who:
                    return (await gate.aview(request)).who  # a member, not only a token

                return claims
            case 'page':
                return _page
            case 'filter':
                model = mark.model
                assert model is not None
                paged = any(m.kind == 'page' for m in marks.values())
                reserved = {'after', 'size'} if paged else set()

                async def where(request: Request[Any, Any, Any]) -> Where | None:
                    view = await gate.aview(request)
                    return parse_filter(
                        view,
                        model,
                        request.query_params.multi_items(),
                        reserved=reserved,
                        now=gate.store.engine.clock(),
                    )

                return where
        raise TypeError(f'unknown marker {mark.kind!r}')

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        app_config.exception_handlers = {**app_config.exception_handlers, **EXCEPTION_HANDLERS}
        for handler in _handlers(app_config.route_handlers):
            hints = typing.get_type_hints(handler.fn, include_extras=True)
            marks = {name: m for name, hint in hints.items() if (m := _mark_of(hint))}
            if not marks:
                continue
            deps = dict(handler.dependencies or {})
            for name, mark in marks.items():
                deps[name] = Provide(self._provider(mark, marks))
            handler.dependencies = deps
        if self.routes:
            gate = self.gate
            app_config.route_handlers = [
                *app_config.route_handlers,
                router(gate.store, gate.roles, auth=gate.auth),
            ]
        return app_config


def _handlers(items: Iterable[Any]) -> Iterable[HTTPRouteHandler]:
    """Route handlers given to the app directly (a router's own are left as they are)."""
    for item in items:
        if isinstance(item, HTTPRouteHandler):
            yield item
