# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A small S3 client on the standard library: the backup target for any S3-compatible store.

It makes five calls, from the oldest core of the S3 API, where S3-compatible stores agree: put
an object (PUT), get one (GET), head one (HEAD), list a prefix (ListObjectsV2) and delete one
(DELETE). Requests are signed with AWS Signature Version 4 and static keys. Each object goes in
one request: there is no multipart upload, and an object larger than one request may carry is
refused before anything is sent. The store is told each upload's sha256, which it checks.

With `https` the server's certificate is always verified, against the system's authorities or
the file `ca_file` names; nothing turns that off. Plain `http` is for a server on this host.
Every object a backup writes is written once under its own name, so any request is safe to send
again: a failure that may pass on a second try (a dropped connection, a timeout, a 5xx answer, a
request to slow down) is retried a bounded number of times, and an answer the store gives as
final (a refusal, a missing bucket, a bad signature) is not.

The secret key is kept out of `repr`, of every error and of everything the library writes.
"""

from __future__ import annotations

import hashlib
import hmac
import http.client
import ipaddress
import os
import ssl
import threading
import time
import xml.etree.ElementTree as ElementTree
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import BinaryIO
from urllib.parse import quote, urlsplit

__all__ = ['S3', 'S3Error', 'ObjectTooLarge', 'MAX_OBJECT', 'sign']

MAX_OBJECT = 5 * 1024**3  # bytes one PUT may carry on S3 (5 GiB)
EMPTY = hashlib.sha256(b'').hexdigest()
BLOCK = 1 << 20
RETRY_STATUS = frozenset({408, 429, 500, 502, 503, 504})
RETRY_CODES = frozenset({'RequestTimeout', 'SlowDown', 'InternalError', 'ServiceUnavailable'})
UNRESERVED = '-_.~'


class S3Error(OSError):
    """A request the store refused, or that failed after its retries.

    `status` is the HTTP status (0: no answer), `code` the store's error code, if it gave one.
    """

    def __init__(self, message: str, *, status: int = 0, code: str = '') -> None:
        super().__init__(message)
        self.status, self.code = status, code


class ObjectTooLarge(S3Error):
    """An object larger than one request may carry (multipart upload is not built)."""


def _encode(text: str, *, slash: bool) -> str:
    """URI-encode as Signature Version 4 does: unreserved characters stay, and `/` only in a
    path."""
    return quote(text, safe=UNRESERVED + ('/' if slash else ''))


def _hmac(key: bytes, text: str) -> bytes:
    return hmac.new(key, text.encode(), hashlib.sha256).digest()


def sign(
    method: str,
    host: str,
    path: str,
    query: Mapping[str, str],
    headers: Mapping[str, str],
    payload: str,
    *,
    access_key: str,
    secret_key: str,
    region: str,
    when: datetime,
) -> dict[str, str]:
    """The headers that sign a request with AWS Signature Version 4 (service `s3`).

    `path` is the request's path before encoding, `query` its parameters, `headers` any others
    to sign (lower-case names), `payload` the hex sha256 of the body. Returns every signed
    header plus `authorization`.
    """
    stamp = when.astimezone(UTC).strftime('%Y%m%dT%H%M%SZ')
    day = stamp[:8]
    signed = {
        **{name.lower(): ' '.join(value.strip().split()) for name, value in headers.items()},
        'host': host,
        'x-amz-content-sha256': payload,
        'x-amz-date': stamp,
    }
    names = sorted(signed)
    canonical = '\n'.join(
        [
            method,
            _encode(path, slash=True),
            '&'.join(
                f'{_encode(key, slash=False)}={_encode(value, slash=False)}'
                for key, value in sorted(query.items())
            ),
            ''.join(f'{name}:{signed[name]}\n' for name in names),
            ';'.join(names),
            payload,
        ]
    )
    scope = f'{day}/{region}/s3/aws4_request'
    to_sign = '\n'.join(
        ['AWS4-HMAC-SHA256', stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()]
    )
    key = _hmac(
        _hmac(_hmac(_hmac(f'AWS4{secret_key}'.encode(), day), region), 's3'), 'aws4_request'
    )
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    signed['authorization'] = (
        f'AWS4-HMAC-SHA256 Credential={access_key}/{scope}, '
        f'SignedHeaders={";".join(names)}, Signature={signature}'
    )
    return signed


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as reader:
        while block := reader.read(BLOCK):
            digest.update(block)
    return digest.hexdigest()


def _error(body: bytes) -> tuple[str, str]:
    """The code and message of an S3 error document ('' when there is none)."""
    try:
        root = ElementTree.fromstring(body)
    except ElementTree.ParseError:
        return '', ''
    return root.findtext('Code') or '', root.findtext('Message') or ''


def _tag(element: ElementTree.Element, name: str) -> str | None:
    """A child's text, whatever namespace the document uses."""
    for child in element:
        if child.tag == name or child.tag.endswith('}' + name):
            return child.text
    return None


def _children(element: ElementTree.Element, name: str) -> Iterator[ElementTree.Element]:
    for child in element:
        if child.tag == name or child.tag.endswith('}' + name):
            yield child


def _loopback(host: str) -> bool:
    if host == 'localhost':
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class S3:
    """A bucket, or a prefix in one, on an S3-compatible store: a backup target.

        S3('tasks-backups', prefix='prod', endpoint='https://s3.example.org',
           access_key=..., secret_key=...)

    `endpoint` is the store's address (default: AWS's for the region). `addressing` is `path`
    (`endpoint/bucket/key`, which every S3-compatible store accepts) or `virtual`
    (`bucket.endpoint/key`). `ca_file` is a private certificate authority, as a PEM file.
    `retries` bounds the tries of a request that may pass again, with a growing pause between
    them from `backoff` seconds. `max_object` is the largest object one request may carry.
    `requests` counts the requests made.
    """

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str = '',
        endpoint: str = '',
        region: str = 'us-east-1',
        access_key: str,
        secret_key: str,
        addressing: str = 'path',
        ca_file: str | os.PathLike[str] | None = None,
        timeout: float = 60.0,
        retries: int = 5,
        backoff: float = 0.5,
        max_object: int = MAX_OBJECT,
        page_size: int = 1000,
    ) -> None:
        if not bucket or '/' in bucket:
            raise ValueError(f'not a bucket name: {bucket!r}')
        if addressing == 'virtual' and endpoint and ':' in (urlsplit(endpoint).hostname or ''):
            raise ValueError('virtual addressing needs a host name, not an IP address')
        if addressing not in ('path', 'virtual'):
            raise ValueError(f"addressing is 'path' or 'virtual', not {addressing!r}")
        if not access_key or not secret_key:
            raise ValueError('an S3 target needs an access key and a secret key')
        address = urlsplit(endpoint or f'https://s3.{region}.amazonaws.com')
        if address.scheme not in ('http', 'https') or not address.hostname:
            raise ValueError(f'not an endpoint: {endpoint!r} (https://host[:port], or http://)')
        if address.scheme == 'http' and not _loopback(address.hostname):
            raise ValueError(
                f'plain http is only for a server on this host, not {address.hostname}: use https'
            )
        self.bucket = bucket
        self.prefix = prefix.strip('/')
        self.endpoint = f'{address.scheme}://{address.netloc}'
        self.region = region
        self.access_key = access_key
        self._secret = secret_key
        self.addressing = addressing
        self.ca_file = None if ca_file is None else Path(ca_file)
        self.timeout = timeout
        self.retries = max(1, retries)
        self.backoff = backoff
        self.max_object = max_object
        self.page_size = page_size
        self.requests = 0
        self._tls = address.scheme == 'https'
        self._port = address.port
        self._host = address.hostname
        self._base = address.path.rstrip('/')
        self._local = threading.local()
        self._context: ssl.SSLContext | None = None
        if self._tls:
            self._context = ssl.create_default_context(
                cafile=None if self.ca_file is None else str(self.ca_file)
            )

    def __repr__(self) -> str:
        prefix = f', prefix={self.prefix!r}' if self.prefix else ''
        return f'S3({self.bucket!r}{prefix}, endpoint={self.endpoint!r})'

    def address(self) -> dict[str, str | None]:
        """Where this target is: what a store records of the target that holds its offloaded
        chunks (hypersqlite.offload). Never a key."""
        if '@' in urlsplit(self.endpoint).netloc:
            raise ValueError('an endpoint with a user or password in it is not recorded')
        if self._base:
            raise ValueError(f'an endpoint with a path ({self._base}) is not read by DuckDB')
        return {
            'bucket': self.bucket,
            'prefix': self.prefix,
            'endpoint': self.endpoint,
            'region': self.region,
            'addressing': self.addressing,
            'ca_file': None if self.ca_file is None else str(self.ca_file.resolve()),
        }

    def keys(self) -> tuple[str, str]:
        """The keys it signs with, for the library's own DuckDB. Never written, never shown."""
        return self.access_key, self._secret

    def __reduce__(self) -> tuple[object, ...]:
        raise TypeError('an S3 target holds a secret and is not pickled')

    # ------------------------------------------------------------ addressing

    def _key(self, key: str) -> str:
        if not key or key.startswith('/') or '//' in key:
            raise ValueError(f'not a key: {key!r}')
        return f'{self.prefix}/{key}' if self.prefix else key

    def _where(self, key: str | None) -> tuple[str, str]:
        """The host header and the unencoded path of a request for an object (or the bucket)."""
        port = f':{self._port}' if self._port else ''
        name = f'[{self._host}]' if ':' in self._host else self._host  # an IPv6 address
        if self.addressing == 'virtual':
            host = f'{self.bucket}.{name}{port}'
            path = f'{self._base}/{key or ""}'
        else:
            host = f'{name}{port}'
            path = f'{self._base}/{self.bucket}/{key or ""}'
        return host, path

    def _connection(self, host: str) -> http.client.HTTPConnection:
        held = getattr(self._local, 'connections', None)
        if held is None:
            held = self._local.connections = {}
        conn = held.get(host)
        if conn is None:
            name = f'{self.bucket}.{self._host}' if self.addressing == 'virtual' else self._host
            number = self._port
            if self._tls:
                conn = http.client.HTTPSConnection(
                    name, number, timeout=self.timeout, context=self._context
                )
            else:
                conn = http.client.HTTPConnection(name, number, timeout=self.timeout)
            held[host] = conn
        return conn

    def _drop(self, host: str) -> None:
        conn = getattr(self._local, 'connections', {}).pop(host, None)
        if conn is not None:
            conn.close()

    def close(self) -> None:
        """Close this thread's connections."""
        for host in list(getattr(self._local, 'connections', {})):
            self._drop(host)

    # ------------------------------------------------------------ requests

    def _request(
        self,
        method: str,
        key: str | None,
        *,
        query: Mapping[str, str] | None = None,
        body: Path | None = None,
        payload: str = EMPTY,
        into: Path | None = None,
        what: str,
    ) -> tuple[int, Mapping[str, str], bytes]:
        """Send one request, retrying what may pass again. Returns the status, the headers and
        the body (the body is streamed to `into` instead when given and the answer is 200)."""
        host, path = self._where(key)
        query = dict(query or {})
        target = _encode(path, slash=True)
        if query:
            target += '?' + '&'.join(
                f'{_encode(k, slash=False)}={_encode(v, slash=False)}'
                for k, v in sorted(query.items())
            )
        extra = {'content-length': str(body.stat().st_size)} if body is not None else {}
        last: str = ''
        for attempt in range(self.retries):
            if attempt:
                time.sleep(self.backoff * 2 ** (attempt - 1))
            headers = sign(
                method,
                host,
                path,
                query,
                extra,
                payload,
                access_key=self.access_key,
                secret_key=self._secret,
                region=self.region,
                when=datetime.now(UTC),
            )
            conn = self._connection(host)
            self.requests += 1
            reader = body.open('rb') if body is not None else None  # a local error is final
            try:
                try:
                    sent = _Reader(reader) if reader is not None else None
                    conn.request(method, target, body=sent, headers=headers)
                except BrokenPipeError, ConnectionResetError:
                    if reader is None:
                        raise
                    # The server may have answered before reading the whole body (a refusal)
                    # and closed: its answer, if it can still be read, is the one that counts.
                response = conn.getresponse()
                status = response.status
                answer = {name.lower(): value for name, value in response.getheaders()}
                if status == 200 and into is not None:
                    self._stream(response, into, answer)
                    return status, answer, b''
                data = response.read()
            except ssl.SSLCertVerificationError as error:
                self._drop(host)
                raise S3Error(f"{what}: the server's certificate is not trusted: {error}") from None
            except _Local as error:
                self._drop(host)
                raise error.error from None
            except (OSError, http.client.HTTPException, _ShortRead) as error:
                self._drop(host)
                last = f'{type(error).__name__}: {error}' if str(error) else type(error).__name__
                continue
            finally:
                if reader is not None:
                    reader.close()
            if answer.get('connection', '').lower() == 'close':
                self._drop(host)
            if status < 300 or (status == 404 and method != 'PUT') or method == 'HEAD':
                if method == 'HEAD' and status in RETRY_STATUS:
                    last = f'HTTP {status}'
                    continue
                return status, answer, data
            code, message = _error(data)
            if status in RETRY_STATUS or code in RETRY_CODES:
                last = f'HTTP {status} {code}'.rstrip()
                continue
            raise self._failure(what, status, code, message)
        raise S3Error(f'{what}: no answer after {self.retries} tries ({last})', status=0, code='')

    def _failure(self, what: str, status: int, code: str, message: str) -> OSError:
        detail = (
            f'{what}: HTTP {status}{f" {code}" if code else ""}{f": {message}" if message else ""}'
        )
        if status == 403 or code in ('AccessDenied', 'SignatureDoesNotMatch', 'InvalidAccessKeyId'):
            error: OSError = PermissionError(detail)
        else:
            error = S3Error(detail, status=status, code=code)
        return error

    @staticmethod
    def _stream(response: http.client.HTTPResponse, into: Path, answer: Mapping[str, str]) -> None:
        expected = answer.get('content-length')
        size = 0
        try:
            writer = into.open('wb')
        except OSError as error:
            raise _Local(error) from None
        with writer:
            while block := response.read(BLOCK):
                try:
                    writer.write(block)
                except OSError as error:
                    raise _Local(error) from None
                size += len(block)
        if expected is not None and int(expected) != size:
            raise _ShortRead(f'got {size} of {expected} bytes')

    # ------------------------------------------------------------ the Target calls

    def put(self, key: str, source: Path) -> None:
        """Put a file as one object: whole, or not at all."""
        name = self._key(key)
        size = source.stat().st_size
        if size > self.max_object:
            raise ObjectTooLarge(
                f'{key} is {size:,} bytes; one request to S3 carries at most '
                f'{self.max_object:,} (multipart upload is not built)',
                code='EntityTooLarge',
            )
        payload = _file_sha256(source)
        self._request('PUT', name, body=source, payload=payload, what=f'put {key}')

    def get(self, key: str, into: Path) -> None:
        """Get an object into a file; FileNotFoundError when there is none."""
        status, _, data = self._request('GET', self._key(key), into=into, what=f'get {key}')
        if status == 404:
            code, message = _error(data)
            if code not in ('', 'NoSuchKey'):
                raise self._failure(f'get {key}', status, code, message)
            raise FileNotFoundError(f'no object {key}')

    def head(self, key: str) -> int | None:
        """An object's size, or None when it is absent."""
        status, answer, _ = self._request('HEAD', self._key(key), what=f'head {key}')
        if status == 404:
            return None
        if status != 200:
            raise self._failure(f'head {key}', status, '', '')
        try:
            return int(answer['content-length'])
        except KeyError, ValueError:
            raise S3Error(f'head {key}: the answer gives no size', status=status) from None

    def list(self, prefix: str) -> Iterator[tuple[str, int]]:
        """Every key under a prefix, with its size (ListObjectsV2, a page at a time)."""
        full = f'{self.prefix}/{prefix}' if self.prefix else prefix
        strip = len(self.prefix) + 1 if self.prefix else 0
        token: str | None = None
        while True:
            query = {'list-type': '2', 'prefix': full, 'max-keys': str(self.page_size)}
            if token is not None:
                query['continuation-token'] = token
            status, _, data = self._request('GET', None, query=query, what=f'list {prefix}')
            if status == 404:
                code, message = _error(data)
                raise self._failure(f'list {prefix}', status, code, message)
            try:
                root = ElementTree.fromstring(data)
                if root.tag.rpartition('}')[2] != 'ListBucketResult':
                    raise ElementTree.ParseError(root.tag)
            except ElementTree.ParseError:
                raise S3Error(
                    f'list {prefix}: the answer is not a listing ({data[:80]!r})', status=status
                ) from None
            for item in _children(root, 'Contents'):
                name, size = _tag(item, 'Key'), _tag(item, 'Size')
                if name is not None and size is not None:
                    yield name[strip:], int(size)
            if (_tag(root, 'IsTruncated') or '').lower() != 'true':
                return
            token = _tag(root, 'NextContinuationToken')
            if not token:
                raise S3Error(f'list {prefix}: a truncated page with no continuation token')

    def delete(self, key: str) -> None:
        """Delete an object (no error when it is absent)."""
        status, _, data = self._request('DELETE', self._key(key), what=f'delete {key}')
        if status == 404:
            code, message = _error(data)
            if code not in ('', 'NoSuchKey'):
                raise self._failure(f'delete {key}', status, code, message)


class _ShortRead(Exception):
    """A body that ended before its length: the connection dropped."""


class _Local(Exception):
    """A local file could not be written: final, not a network error to retry."""

    def __init__(self, error: OSError) -> None:
        super().__init__(str(error))
        self.error = error


class _Reader:
    """A file as a request body, read a block at a time (http.client sends what read()
    returns, in blocks of its own choosing)."""

    def __init__(self, file: BinaryIO) -> None:
        self.file = file

    def read(self, size: int = BLOCK) -> bytes:
        return self.file.read(size)
