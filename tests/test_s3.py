# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The S3 client: signatures against AWS's published examples; requests, retries, final errors,
paging and TLS against a loopback stand-in that checks every signature; and, when
HYPERSQLITE_S3_ENDPOINT names one, backup and restore against a real S3-compatible server.

Nothing here reaches past the loopback address unless an endpoint is given, and nothing needs a
secret: the keys are throwaway ones the server was started with.
"""

from __future__ import annotations

import hashlib
import json
import os
import ssl
import threading
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, unquote, urlsplit
from xml.sax.saxutils import escape

import pytest
from world import World, build

from hypersqlite.backup import S3, backups, probe, restore, verify
from hypersqlite.s3 import ObjectTooLarge, S3Error, sign

ACCESS, SECRET = 'TESTACCESSKEY', 'test-secret-key-never-shown'

# ---------------------------------------------------------------- signatures


AWS_KEY, AWS_SECRET = 'AKIAIOSFODNN7EXAMPLE', 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY'
EMPTY = hashlib.sha256(b'').hexdigest()
HOST = 'examplebucket.s3.amazonaws.com'


@pytest.mark.parametrize(
    ('method', 'path', 'query', 'headers', 'payload', 'signature'),
    [  # the examples in AWS's documentation of Signature Version 4 for S3
        (
            'GET',
            '/test.txt',
            {},
            {'range': 'bytes=0-9'},
            EMPTY,
            'f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41',
        ),
        (
            'PUT',
            '/test$file.text',
            {},
            {'date': 'Fri, 24 May 2013 00:00:00 GMT', 'x-amz-storage-class': 'REDUCED_REDUNDANCY'},
            hashlib.sha256(b'Welcome to Amazon S3.').hexdigest(),
            '98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd',
        ),
        (
            'GET',
            '/',
            {'lifecycle': ''},
            {},
            EMPTY,
            'fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543',
        ),
        (
            'GET',
            '/',
            {'max-keys': '2', 'prefix': 'J'},
            {},
            EMPTY,
            '34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7',
        ),
    ],
)
def test_signatures_match_aws_examples(
    method: str,
    path: str,
    query: dict[str, str],
    headers: dict[str, str],
    payload: str,
    signature: str,
) -> None:
    signed = sign(
        method,
        HOST,
        path,
        query,
        headers,
        payload,
        access_key=AWS_KEY,
        secret_key=AWS_SECRET,
        region='us-east-1',
        when=datetime(2013, 5, 24, tzinfo=UTC),
    )
    assert signed['authorization'].endswith(f'Signature={signature}')
    assert signed['authorization'].startswith(f'AWS4-HMAC-SHA256 Credential={AWS_KEY}/20130524/')


# ---------------------------------------------------------------- a loopback stand-in


class Store:
    """What the stand-in holds, and the faults it will answer with next."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.faults: list[tuple[Any, ...]] = []
        self.requests: list[tuple[str, str]] = []
        self.bad_signatures = 0
        self.lock = threading.Lock()


def handler(store: Store, secret: str = SECRET) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, *args: object) -> None:
            pass

        def _answer(
            self, status: int, body: bytes = b'', headers: dict[str, str] | None = None
        ) -> None:
            self.send_response(status)
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            if 'Content-Length' not in (headers or {}):
                self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            if self.command != 'HEAD':
                self.wfile.write(body)

        def _error(self, status: int, code: str, message: str = '') -> None:
            body = f'<Error><Code>{code}</Code><Message>{message}</Message></Error>'.encode()
            self._answer(status, body, {'Content-Type': 'application/xml'})

        def _handle(self) -> None:
            split = urlsplit(self.path)
            path = unquote(split.path)
            query = dict(parse_qsl(split.query, keep_blank_values=True))
            with store.lock:
                store.requests.append((self.command, path))
                fault = store.faults.pop(0) if store.faults else None
            if fault is not None and fault[0] == 'refuse':  # before reading the body
                self.close_connection = True
                return self._error(403, 'AccessDenied', 'refused before the body')
            length = int(self.headers.get('Content-Length') or 0)
            body = self.rfile.read(length) if length else b''
            # the signature, recomputed from what arrived on the wire
            names = self.headers['authorization'].split('SignedHeaders=')[1].split(',')[0]
            extra = {
                name: self.headers[name]
                for name in names.split(';')
                if name not in ('host', 'x-amz-content-sha256', 'x-amz-date')
            }
            when = datetime.strptime(self.headers['x-amz-date'], '%Y%m%dT%H%M%SZ').replace(
                tzinfo=UTC
            )
            want = sign(
                self.command,
                self.headers['host'],
                path,
                query,
                extra,
                self.headers['x-amz-content-sha256'],
                access_key=ACCESS,
                secret_key=secret,
                region='us-east-1',
                when=when,
            )['authorization']
            if want != self.headers['authorization']:
                store.bad_signatures += 1
                return self._error(403, 'SignatureDoesNotMatch', 'signature mismatch')
            if body and hashlib.sha256(body).hexdigest() != self.headers['x-amz-content-sha256']:
                return self._error(400, 'XAmzContentSHA256Mismatch')
            if fault is not None:
                kind = fault[0]
                if kind == 'status':
                    return self._error(fault[1], fault[2] if len(fault) > 2 else '')
                if kind == 'drop':
                    self.close_connection = True
                    self.connection.shutdown(2)
                    return None
                if kind == 'html':
                    page = b'<html><body>a proxy page</body></html>'
                    return self._answer(200, page, {'Content-Type': 'text/html'})
                if kind == 'nolength':
                    self.send_response(200)
                    self.send_header('Transfer-Encoding', 'chunked')
                    self.end_headers()
                    self.close_connection = True
                    return None
                if kind == 'short':
                    self.send_response(200)
                    self.send_header('Content-Length', '1000')
                    self.end_headers()
                    self.wfile.write(b'x' * 10)
                    self.close_connection = True
                    return None
            bucket, _, key = path.lstrip('/').partition('/')
            if bucket != 'bucket':
                return self._error(404, 'NoSuchBucket')
            if self.command == 'PUT':
                store.objects[(bucket, key)] = body
                return self._answer(200)
            if self.command in ('GET', 'HEAD') and key:
                data = store.objects.get((bucket, key))
                if data is None:
                    return self._error(404, 'NoSuchKey')
                return self._answer(200, data, {'Content-Length': str(len(data))})
            if self.command == 'DELETE':
                store.objects.pop((bucket, key), None)
                return self._answer(204)
            if self.command == 'GET' and query.get('list-type') == '2':
                prefix, after = query.get('prefix', ''), query.get('continuation-token', '')
                size = int(query.get('max-keys', '1000'))
                keys = sorted(k for b, k in store.objects if b == bucket and k.startswith(prefix))
                keys = [k for k in keys if k > after]
                page, more = keys[:size], len(keys) > size
                items = ''.join(
                    f'<Contents><Key>{escape(k)}</Key>'
                    f'<Size>{len(store.objects[(bucket, k)])}</Size></Contents>'
                    for k in page
                )
                token = (
                    f'<NextContinuationToken>{escape(page[-1])}</NextContinuationToken>'
                    if more
                    else ''
                )
                xml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    f'<Name>{bucket}</Name><KeyCount>{len(page)}</KeyCount>'
                    f'<IsTruncated>{"true" if more else "false"}</IsTruncated>{token}{items}'
                    '</ListBucketResult>'
                ).encode()
                return self._answer(200, xml, {'Content-Type': 'application/xml'})
            return self._error(400, 'InvalidRequest')

        do_GET = do_PUT = do_HEAD = do_DELETE = _handle  # noqa: N815

    return Handler


@pytest.fixture
def standin() -> Iterator[tuple[Store, str]]:
    store = Store()
    server = ThreadingHTTPServer(('127.0.0.1', 0), handler(store))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield store, f'http://127.0.0.1:{server.server_address[1]}'
    server.shutdown()
    server.server_close()


def client(endpoint: str, **kwargs: Any) -> S3:
    given = {'access_key': ACCESS, 'secret_key': SECRET, 'backoff': 0.01, 'endpoint': endpoint}
    return S3('bucket', **{**given, **kwargs})


def test_the_five_calls(standin: tuple[Store, str], tmp_path: Path) -> None:
    store, endpoint = standin
    s3 = client(endpoint, prefix='site/one', page_size=2)
    source = tmp_path / 'source'
    source.write_bytes(b'hello' * 1000)
    for name in ('a', 'b c', 'd/e', 'f+g', 'h~i'):
        s3.put(f'chunks/task/{name}', source)
    assert ('bucket', 'site/one/chunks/task/b c') in store.objects
    assert s3.head('chunks/task/a') == 5000 and s3.head('chunks/task/zzz') is None
    assert [key for key, _ in s3.list('chunks/task/')] == [
        'chunks/task/a',
        'chunks/task/b c',
        'chunks/task/d/e',
        'chunks/task/f+g',
        'chunks/task/h~i',
    ]
    assert sum(1 for method, path in store.requests if '/site/one' not in path) == 3  # 3 pages
    back = tmp_path / 'back'
    s3.get('chunks/task/b c', back)
    assert back.read_bytes() == source.read_bytes()
    with pytest.raises(FileNotFoundError):
        s3.get('chunks/task/zzz', back)
    s3.delete('chunks/task/a')
    assert s3.head('chunks/task/a') is None
    assert store.bad_signatures == 0
    assert probe(s3).ok


def test_what_may_pass_again_is_retried(standin: tuple[Store, str], tmp_path: Path) -> None:
    store, endpoint = standin
    s3 = client(endpoint)
    source = tmp_path / 'source'
    source.write_bytes(b'x' * 100)
    store.faults = [('status', 503, 'SlowDown'), ('drop',), ('status', 500)]
    s3.put('a', source)
    assert store.objects[('bucket', 'a')] == b'x' * 100
    store.faults = [('short',), ('status', 400, 'RequestTimeout')]
    s3.get('a', tmp_path / 'back')
    assert (tmp_path / 'back').read_bytes() == b'x' * 100
    store.faults = [('status', 503)] * 10
    before = s3.requests
    with pytest.raises(S3Error, match='no answer after 5 tries'):
        s3.head('a')
    assert s3.requests - before == 5


def test_a_final_answer_is_not_retried(standin: tuple[Store, str], tmp_path: Path) -> None:
    store, endpoint = standin
    source = tmp_path / 'source'
    source.write_bytes(b'x')
    s3 = client(endpoint)
    store.faults = [('status', 400, 'InvalidArgument')]
    before = s3.requests
    with pytest.raises(S3Error, match='InvalidArgument') as caught:
        s3.put('a', source)
    assert s3.requests - before == 1 and caught.value.status == 400
    missing = S3('nope', endpoint=endpoint, access_key=ACCESS, secret_key=SECRET)
    with pytest.raises(S3Error, match='NoSuchBucket'):
        missing.put('a', source)
    with pytest.raises(S3Error, match='NoSuchBucket'):
        list(missing.list(''))
    with pytest.raises(S3Error, match='NoSuchBucket'):
        missing.get('a', tmp_path / 'back')


def test_a_local_error_is_final(standin: tuple[Store, str], tmp_path: Path) -> None:
    """A file that cannot be read or written here is not the network: no retry."""
    store, endpoint = standin
    s3 = client(endpoint)
    source = tmp_path / 'source'
    source.write_bytes(b'x' * 100)
    s3.put('a', source)
    before = s3.requests
    with pytest.raises(FileNotFoundError):
        s3.get('a', tmp_path / 'no' / 'such' / 'folder' / 'back')
    assert s3.requests - before == 1
    with pytest.raises(FileNotFoundError):
        s3.put('b', tmp_path / 'missing')
    assert s3.requests - before == 1


def test_a_refusal_before_the_body_is_heard(standin: tuple[Store, str], tmp_path: Path) -> None:
    """A server that refuses a large put before reading it, and closes, gives its answer."""
    store, endpoint = standin
    s3 = client(endpoint)
    source = tmp_path / 'source'
    source.write_bytes(os.urandom(32 << 20))
    store.faults = [('refuse',)]
    before = s3.requests
    with pytest.raises(PermissionError, match='AccessDenied'):
        s3.put('a', source)
    assert s3.requests - before == 1


def test_answers_that_are_not_s3_are_errors(standin: tuple[Store, str], tmp_path: Path) -> None:
    store, endpoint = standin
    s3 = client(endpoint)
    store.faults = [('html',)]
    with pytest.raises(S3Error, match='not a listing'):
        list(s3.list('chunks/'))
    store.faults = [('nolength',)]
    with pytest.raises(S3Error, match='gives no size'):
        s3.head('a')


def test_an_ipv6_endpoint() -> None:
    s3 = S3('b', endpoint='http://[::1]:9000/gw', access_key='k', secret_key='s')
    assert s3._where('x') == ('[::1]:9000', '/gw/b/x')
    conn = s3._connection('[::1]:9000')
    assert (conn.host, conn.port) == ('::1', 9000)
    with pytest.raises(ValueError, match='virtual addressing'):
        S3(
            'b',
            endpoint='https://[2001:db8::1]',
            addressing='virtual',
            access_key='k',
            secret_key='s',
        )


def test_the_secret_never_shows(standin: tuple[Store, str], tmp_path: Path) -> None:
    store, endpoint = standin
    wrong = 'a-wrong-secret-that-must-not-show'
    s3 = S3('bucket', endpoint=endpoint, access_key=ACCESS, secret_key=wrong, backoff=0.01)
    source = tmp_path / 'source'
    source.write_bytes(b'x')
    with pytest.raises(PermissionError) as caught:
        s3.put('a', source)
    assert 'SignatureDoesNotMatch' in str(caught.value)
    for text in (str(caught.value), repr(s3), str(vars(caught.value))):
        assert wrong not in text and SECRET not in text
    assert wrong not in repr(s3)
    with pytest.raises(TypeError):
        import pickle

        pickle.dumps(s3)
    report = probe(s3)
    assert not report.ok and all(wrong not in text for text in report.errors.values())


def test_an_object_too_large_is_refused_before_sending(
    standin: tuple[Store, str], tmp_path: Path
) -> None:
    store, endpoint = standin
    s3 = client(endpoint, max_object=10)
    source = tmp_path / 'source'
    source.write_bytes(b'x' * 11)
    with pytest.raises(ObjectTooLarge, match='chunks/task/x.db.zst is 11 bytes; .* at most 10'):
        s3.put('chunks/task/x.db.zst', source)
    assert store.requests == []


def test_addressing_and_endpoints() -> None:
    path = S3('b', endpoint='https://s3.example.org:9000/gw', access_key='k', secret_key='s')
    assert path._where('x/y') == ('s3.example.org:9000', '/gw/b/x/y')
    virtual = S3(
        'b', endpoint='https://s3.example.org', addressing='virtual', access_key='k', secret_key='s'
    )
    assert virtual._where('x/y') == ('b.s3.example.org', '/x/y')
    aws = S3('b', region='eu-west-1', access_key='k', secret_key='s')
    assert aws.endpoint == 'https://s3.eu-west-1.amazonaws.com'
    for bad in (
        {'endpoint': 'ftp://x'},
        {'endpoint': 'http://s3.example.org'},
        {'addressing': 'other'},
        {'secret_key': ''},
    ):
        with pytest.raises(ValueError):
            S3('b', **{'access_key': 'k', 'secret_key': 's', **bad})
    with pytest.raises(ValueError):
        S3('a/b', access_key='k', secret_key='s')
    with pytest.raises(FileNotFoundError):
        S3('b', endpoint='https://x', ca_file='/no/such/ca.pem', access_key='k', secret_key='s')
    assert path._context is not None and path._context.verify_mode == ssl.CERT_REQUIRED
    assert path._context.check_hostname


def test_tls_is_verified(tmp_path: Path) -> None:
    """A server whose certificate no authority given vouches for is refused at once; with its
    authority as ca_file, it is trusted."""
    crypto = pytest.importorskip('cryptography')
    del crypto
    import ipaddress
    from datetime import timedelta

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'loopback test')])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(hours=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address('127.0.0.1'))]),
            critical=False,
        )
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    pem = tmp_path / 'cert.pem'
    pem.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    secret = tmp_path / 'key.pem'
    secret.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    store = Store()
    server = ThreadingHTTPServer(('127.0.0.1', 0), handler(store))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(pem, secret)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        endpoint = f'https://127.0.0.1:{server.server_address[1]}'
        source = tmp_path / 'source'
        source.write_bytes(b'x')
        untrusted = client(endpoint)
        with pytest.raises(S3Error, match='not trusted'):
            untrusted.put('a', source)
        assert untrusted.requests == 1
        trusted = client(endpoint, ca_file=pem)
        trusted.put('a', source)
        assert trusted.head('a') == 1
    finally:
        server.shutdown()
        server.server_close()


def test_backup_and_restore_through_the_standin(standin: tuple[Store, str], tmp_path: Path) -> None:
    store, endpoint = standin
    world = build(tmp_path / 'world', hours=3, per_hour=20)
    try:
        s3 = client(endpoint, prefix='prod')
        first = world.db.backup(s3)
        sent = len(store.requests)
        second = world.db.backup(s3)
        assert first is not None and second is not None and second.reused == second.shared
        assert first.limit == s3.max_object and 0 < first.largest < first.written
        assert first.largest_key.startswith(('chunks/', f'backups/{first.name}/'))
        assert first.requests == sent  # every HTTP request, list pages too
        assert [item.name for item in backups(s3)] == [second.name, first.name]
        assert verify(s3, full=True).ok
        report = restore(s3, tmp_path / 'restored')
        assert report.name == second.name
        assert store.bad_signatures == 0
        manifest = store.objects[('bucket', f'prod/backups/{second.name}/manifest.json')]
        for text in (manifest.decode(), repr(first), repr(second), repr(s3)):
            assert SECRET not in text and ACCESS not in text
        assert json.loads(manifest)['parent']['name'] == first.name
    finally:
        world.close()


def test_the_commands_reach_s3(
    standin: tuple[Store, str], tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    from cmdkit.app import ApplicationGroup
    from world import Host, Task

    from hypersqlite.commands import Database, DatabaseCommand

    class App(ApplicationGroup):
        """An application."""

        name = 'app'
        config_files = ()
        models = (Host, Task)
        commands = (DatabaseCommand,)

    store, endpoint = standin
    world = build(tmp_path / 'world', hours=2, per_hour=10)
    Database.database_clock = world.clock  # type: ignore[misc]
    try:
        environ = {
            'APP_DATABASE_PATH': str(world.db.engine.path),
            'APP_BACKUP_TARGET': 's3://bucket/prod/site',
            'APP_BACKUP_ENDPOINT': endpoint,
            'APP_BACKUP_ACCESS_KEY': ACCESS,
            'APP_BACKUP_SECRET_KEY': SECRET,
        }
        assert App.main(['db', 'probe'], environ=environ) == 0
        assert App.main(['db', 'backup'], environ=environ) == 0
        assert ' one request takes: ' in capsys.readouterr().out
        assert App.main(['db', 'verify', '--full'], environ=environ) == 0
        restored = dict(environ, APP_DATABASE_PATH=str(tmp_path / 'restored'))
        assert App.main(['db', 'restore'], environ=restored) == 0
        assert App.main(['db', 'check'], environ=restored) == 0
        assert any(key.startswith('prod/site/backups/') for _, key in store.objects)
        wrong = dict(environ, APP_BACKUP_SECRET_KEY='a-wrong-secret-that-must-not-show')
        assert App.main(['db', 'backup'], environ=wrong) != 0
        assert App.main(['db', 'probe'], environ=wrong) == 69
        missing = {k: v for k, v in environ.items() if k != 'APP_BACKUP_SECRET_KEY'}
        assert App.main(['db', 'backups'], environ=missing) == 78
        remote = dict(environ, APP_BACKUP_ENDPOINT='http://s3.example.org')
        assert App.main(['db', 'backups'], environ=remote) == 78
        out = capsys.readouterr()
        for text in (out.out, out.err):
            assert SECRET not in text and 'a-wrong-secret-that-must-not-show' not in text
        assert 'backup.secret_key' in out.err and 'plain http' in out.err
    finally:
        Database.database_clock = None  # type: ignore[misc]
        world.close()


# ---------------------------------------------------------------- a real S3-compatible server


ENDPOINT = os.environ.get('HYPERSQLITE_S3_ENDPOINT', '')
real_server = pytest.mark.skipif(
    not ENDPOINT, reason='no S3-compatible server given (HYPERSQLITE_S3_ENDPOINT)'
)


@pytest.fixture
def real() -> S3:
    return S3(
        os.environ.get('HYPERSQLITE_S3_BUCKET', 'hypersqlite-tests'),
        prefix=f'test-{uuid.uuid4().hex[:12]}',
        endpoint=ENDPOINT,
        region=os.environ.get('HYPERSQLITE_S3_REGION', 'us-east-1'),
        access_key=os.environ.get('HYPERSQLITE_S3_ACCESS_KEY', ''),
        secret_key=os.environ.get('HYPERSQLITE_S3_SECRET_KEY', ''),
        page_size=3,
    )


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path / 'world', hours=4, per_hour=30)
    yield made
    made.close()


@real_server
def test_a_real_server_takes_the_five_calls(real: S3, tmp_path: Path) -> None:
    report = probe(real)
    assert report.ok, report.errors
    source = tmp_path / 'source'
    source.write_bytes(os.urandom(300_000))
    keys = [f'chunks/task/{i:02d}.v0-abc.db.zst' for i in range(7)]
    for key in keys:
        real.put(key, source)
    assert [key for key, _ in real.list('chunks/task/')] == keys  # three pages of three
    assert all(size == 300_000 for _, size in real.list('chunks/'))
    assert real.head(keys[0]) == 300_000 and real.head('chunks/task/none') is None
    back = tmp_path / 'back'
    real.get(keys[3], back)
    assert back.read_bytes() == source.read_bytes()
    with pytest.raises(FileNotFoundError):
        real.get('chunks/task/none', back)
    real.delete(keys[0])
    assert real.head(keys[0]) is None


@real_server
def test_backup_and_restore_on_a_real_server(real: S3, world: World, tmp_path: Path) -> None:
    from test_backup import oracle_rows, rows

    first = world.db.backup(real)
    assert first is not None and first.uploaded == first.shared + first.live + 1
    second = world.db.backup(real)
    assert second is not None and second.reused == second.shared and second.uploaded == 2
    assert [item.name for item in backups(real)] == [second.name, first.name]
    assert verify(real, first.name, full=True).ok
    restore(real, tmp_path / 'restored')
    from world import Host, Task

    from hypersqlite import Store

    with Store(tmp_path / 'restored', Host, Task, clock=world.clock) as db:
        assert rows(db) == oracle_rows(world.oracle)
        assert all(report.ok for report in db.engine.check().values())
        third = db.backup(real)
        assert third is not None and third.parent == second.name
        assert third.reused == third.shared


@real_server
def test_a_real_server_refuses_a_wrong_secret(real: S3, tmp_path: Path) -> None:
    wrong = S3(
        real.bucket,
        prefix=real.prefix,
        endpoint=ENDPOINT,
        region=real.region,
        access_key=real.access_key,
        secret_key='not-the-secret-' + uuid.uuid4().hex,
        retries=2,
        backoff=0.01,
    )
    source = tmp_path / 'source'
    source.write_bytes(b'x')
    started = time.monotonic()
    with pytest.raises(PermissionError) as caught:
        wrong.put('a', source)
    assert time.monotonic() - started < 10
    assert wrong._secret not in str(caught.value) and real._secret not in str(caught.value)


@real_server
def test_a_chunk_too_large_for_one_request_stops_the_backup(real: S3, world: World) -> None:
    small = S3(
        real.bucket,
        prefix=real.prefix,
        endpoint=ENDPOINT,
        region=real.region,
        access_key=real.access_key,
        secret_key=real._secret,
        max_object=1000,
    )
    with pytest.raises(ObjectTooLarge, match=r'chunks/task/.*\.db\.zst is .* at most 1,000'):
        world.db.backup(small)
    assert backups(small) == []
