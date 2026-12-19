"""Range-readable gzip checkpoints and FASTA record boundary handling."""

import base64
import ctypes as c
import re
import struct
import zlib
from contextlib import closing


_IO = 256 * 1024
_WINDOW = 32768
_Z_BLOCK = 5


class _ZStream(c.Structure):
    # z_stream from the Lambda Linux system zlib.h. Python's decompressobj
    # cannot serialise state or prime the next block's partial first byte.
    _fields_ = [
        ('next_in', c.c_void_p), ('avail_in', c.c_uint), ('total_in', c.c_ulong),
        ('next_out', c.c_void_p), ('avail_out', c.c_uint), ('total_out', c.c_ulong),
        ('msg', c.c_char_p), ('state', c.c_void_p), ('zalloc', c.c_void_p),
        ('zfree', c.c_void_p), ('opaque', c.c_void_p), ('data_type', c.c_int),
        ('adler', c.c_ulong), ('reserved', c.c_ulong),
    ]


def _library():
    lib = c.CDLL('libz.so.1')
    lib.zlibVersion.restype = c.c_char_p
    return lib


class _Reader:
    """Track the compressed position excluding prefetched bytes."""

    def __init__(self, body, offset):
        self.body = body
        self.offset = offset
        self.buf = b''
        self.pos = 0

    def available(self):
        if self.pos == len(self.buf):
            self.buf = self.body.read(_IO)
            self.pos = 0
        return len(self.buf) - self.pos

    def advance(self, count):
        self.offset += count
        self.pos += count

    def take(self, size):
        result = bytearray()
        while size:
            n = min(size, self.available())
            if not n:
                raise ValueError('Truncated gzip stream')
            result.extend(self.buf[self.pos:self.pos+n])
            self.advance(n)
            size -= n
        return bytes(result)


def _header(reader):
    header = reader.take(10)
    flags = header[3]
    if header[:3] != b'\x1f\x8b\x08' or flags & 0xe0:
        raise ValueError('Invalid gzip member header')
    crc = zlib.crc32(header)
    if flags & 4:
        size = reader.take(2)
        crc = zlib.crc32(size + reader.take(int.from_bytes(size, 'little')), crc)
    for flag in (8, 16):
        if flags & flag:
            while reader.available():
                end = reader.buf.find(b'\0', reader.pos)
                n = (end + 1 if end >= 0 else len(reader.buf)) - reader.pos
                crc = zlib.crc32(reader.take(n), crc)
                if end >= 0:
                    break
            else:
                raise ValueError('Truncated gzip member header')
    if flags & 2 and reader.take(2) != struct.pack('<H', crc & 0xffff):
        raise ValueError('Invalid gzip header checksum')


def _inflate(reader, checkpoint, result, limit):
    lib = _library()
    stream = _ZStream()
    ptr = c.byref(stream)
    if lib.inflateInit2_(ptr, -15, lib.zlibVersion(), c.sizeof(stream)):
        raise RuntimeError('Cannot initialise raw DEFLATE reader')
    try:
        bits = int(checkpoint['bits'])
        if bits and lib.inflatePrime(ptr, bits, int(checkpoint['value'])):
            raise ValueError('Invalid gzip bit checkpoint')
        history = base64.b64decode(checkpoint['window'], validate=True)
        if history and lib.inflateSetDictionary(ptr, history, len(history)):
            raise ValueError('Invalid gzip checkpoint dictionary')
        crc, length = int(checkpoint['crc']), int(checkpoint['length'])
        skip = int(checkpoint.get('skip', 0))
        start = len(result)
        anchor = start
        out = c.create_string_buffer(_IO)
        while True:
            avail = reader.available()
            if not avail:
                raise ValueError('Truncated DEFLATE stream')
            stream.next_in = c.cast(c.c_char_p(reader.buf), c.c_void_p).value + reader.pos
            stream.avail_in = avail
            capacity = min(_IO, skip or limit - len(result))
            stream.next_out = c.addressof(out)
            stream.avail_out = capacity
            status = lib.inflate(ptr, _Z_BLOCK)
            if status not in (0, 1):
                raise ValueError(f'Invalid DEFLATE stream ({status})')
            reader.advance(avail - stream.avail_in)
            block = out[:capacity - stream.avail_out]
            crc = zlib.crc32(block, crc)
            length += len(block)
            if skip:
                # A later boundary can fall within one dictionary of the
                # replayed data, which is intentionally absent from result.
                history = (history + block)[-_WINDOW:]
                skip -= len(block)
            else:
                result.extend(block)
            boundary = stream.data_type & 128
            if status == 1 or (boundary and stream.data_type & 64):
                if skip or reader.take(8) != struct.pack('<II', crc, length & 0xffffffff):
                    raise ValueError('Invalid gzip member checksum or length')
                return None
            if boundary and not skip:
                # The next block can begin in the high bits of the last byte.
                bits = stream.data_type & 7
                anchor = len(result)
                checkpoint = dict(offset=reader.offset, bits=bits, crc=crc, length=length,
                                  value=reader.buf[reader.pos-1] >> (8-bits) if bits else 0)
            if len(result) == limit or (boundary and len(result) >= limit * 0.95):
                # DEFLATE has no maximum block length. Replay only the already
                # emitted prefix of the unfinished block on the next invocation.
                if 'window' not in checkpoint:
                    window = (history + result[max(start, anchor-_WINDOW):anchor])[-_WINDOW:]
                    checkpoint['window'] = base64.b64encode(window).decode('ascii')
                checkpoint['skip'] = int(checkpoint.get('skip', 0)) + len(result) - anchor
                return checkpoint
    finally:
        lib.inflateEnd(ptr)


def read_chunk(open_range, state, limit):
    """Return up to limit bytes and a JSON checkpoint, or None at EOF.

    open_range must pin all reads to the same immutable source object.
    """
    if limit <= 0:
        raise ValueError('Chunk size must be positive')
    if state is not None:
        state = dict(state)
    offset = int(state['offset']) if state else 0
    with closing(open_range(offset)) as body:
        reader = _Reader(body, offset)
        if state is None:
            if not reader.available():
                return b'', None
            if reader.buf[:1] == b'\x1f' and len(reader.buf) == 1:
                reader.buf += body.read(1)
            if reader.buf[:2] != b'\x1f\x8b':
                state = {'plain': True}
        if state and state.get('plain'):
            result = bytearray()
            while len(result) < limit and reader.available():
                result.extend(reader.take(min(limit-len(result), reader.available())))
            next_state = {'plain': True, 'offset': reader.offset} if reader.available() else None
            return bytes(result), next_state

        result = bytearray()
        while reader.available():
            if not state or 'window' not in state:
                if len(result) == limit:
                    return bytes(result), {'offset': reader.offset}
                _header(reader)
                state = dict(offset=reader.offset, bits=0, crc=0, length=0, window='')
            state = _inflate(reader, state, result, limit)
            if state:
                return bytes(result), state
        return bytes(result), None


_HEADER = re.compile(rb'>[^\r\n]*')


def prepare_chunk(data, carry):
    """Keep 22 preceding characters so each 23-character window ends once."""
    carry = carry or {}
    prefix = carry.get('tail', '').encode('ascii')
    if carry.get('header'):
        end = re.search(rb'[\r\n]', data)
        if not end:
            return b'', carry
        data = data[end.start():]
    # Headers may span many chunks. Replace names with a record separator.
    if not carry.get('line_start', True):
        data = b' ' + data
    output = bytearray(b'>chunk\n' + prefix)
    pos = 0
    header = False
    for match in _HEADER.finditer(data):
        if match.start() and data[match.start()-1] not in (10, 13):
            raise ValueError('Malformed FASTA header')
        output.extend(data[pos:match.start()].translate(None, b' \t\r\n'))
        output.extend(b'\n>record\n')
        pos = match.end()
        header = pos == len(data)
    output.extend(data[pos:].translate(None, b' \t\r\n'))
    tail = output[-22:].split(b'\n')[-1].decode('ascii')
    output.append(10)
    return bytes(output), dict(tail=tail, header=header, line_start=data.endswith((b'\r', b'\n')))
