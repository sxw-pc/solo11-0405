"""Encoding semantics for incremental snapshot payloads.

Two on-disk generations are understood, each with an explicit interpreter
identity.  The logical mirror of a chain is always produced by *applying* the
node's real semantics to the parent state — never by treating an absent key as
an empty delta.

* ``legacy-ordered`` (interpreter ``legacy/1``): an ordered list of explicit
  operations.  ``set`` assigns, ``delete`` is an explicit tombstone.  Dropping
  the tombstone while translating the payload is exactly the bug this module
  exists to prevent.
* ``sparse-segments`` (interpreter ``sparse/N``): a table of segments.  Keys
  absent from every segment are *inherited* from the parent (sparse
  inheritance); explicit ``deletes`` tombstone a key; later segments override
  earlier ones, so a delete followed by a recreate resurrects the key.

Encoding identity (hash of the exact stored bytes) and logical identity (hash
of the canonical logical state) are fixed independently: the same logical
mirror may have many encodings.
"""
import hashlib
import json

FORMAT_LEGACY = 'legacy-ordered'
FORMAT_SPARSE = 'sparse-segments'
KNOWN_FORMATS = (FORMAT_LEGACY, FORMAT_SPARSE)
_FORMAT_PREFIX = {FORMAT_LEGACY: 'legacy', FORMAT_SPARSE: 'sparse'}


class FormatError(Exception):
    """A payload cannot be decoded under its declared interpreter.

    ``code`` is a stable machine-readable reason.  Callers must surface the
    code as a hard failure — never substitute an empty delta.
    """

    def __init__(self, code, detail=''):
        super().__init__(code + (': ' + detail if detail else ''))
        self.code = code
        self.detail = detail


def encoding_identity(payload_text):
    """Hash the exact encoded bytes — the encoding identity."""
    if not isinstance(payload_text, str):
        raise FormatError('content_corrupt', 'payload is not text')
    return hashlib.sha256(payload_text.encode('utf-8')).hexdigest()


def logical_digest(state):
    """Hash the canonical logical state — independent of its encoding."""
    blob = json.dumps(state, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False).encode('utf-8')
    return hashlib.sha256(blob).hexdigest()


def interpreter_id_for(fmt, version):
    return '{}/{}'.format(_FORMAT_PREFIX[fmt], version)


def decode(payload_text):
    """Strictly decode stored bytes into (header, delta).

    Returns ``(header, delta)`` where header carries format/interpreter/
    version and delta is the interpreter-neutral operation list.  Raises
    :class:`FormatError` on any unknown format or corruption.
    """
    if not isinstance(payload_text, str) or not payload_text:
        raise FormatError('content_corrupt', 'empty or non-text payload')
    try:
        obj = json.loads(payload_text)
    except (ValueError, TypeError) as exc:
        raise FormatError('content_corrupt', 'invalid json: %s' % exc)
    if not isinstance(obj, dict):
        raise FormatError('content_corrupt', 'payload is not an object')
    fmt = obj.get('format')
    if fmt not in KNOWN_FORMATS:
        raise FormatError('unknown_format', repr(fmt))
    version = obj.get('version')
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise FormatError('content_corrupt', 'bad interpreter version')
    expected_id = interpreter_id_for(fmt, version)
    if obj.get('interpreter') != expected_id:
        raise FormatError('content_corrupt',
                          'interpreter header does not match format/version')
    header = {'format': fmt, 'interpreter': expected_id, 'version': version}
    return header, delta_of(fmt, obj)


def delta_of(fmt, obj):
    """Extract the interpreter-neutral ordered delta from a payload object."""
    if fmt == FORMAT_LEGACY:
        ops = obj.get('ops')
        if not isinstance(ops, list):
            raise FormatError('content_corrupt', 'legacy payload needs an ops list')
        delta = []
        for op in ops:
            if not isinstance(op, list) or len(op) < 2:
                raise FormatError('content_corrupt', 'bad legacy op')
            kind = op[0]
            if kind == 'set':
                if len(op) != 3 or not isinstance(op[1], str):
                    raise FormatError('content_corrupt', 'bad set op')
                delta.append(('set', op[1], op[2]))
            elif kind == 'delete':
                if len(op) != 2 or not isinstance(op[1], str):
                    raise FormatError('content_corrupt', 'bad delete op')
                delta.append(('delete', op[1]))
            else:
                raise FormatError('content_corrupt', 'unknown legacy op %r' % kind)
        return delta
    if fmt == FORMAT_SPARSE:
        segments = obj.get('segments')
        if not isinstance(segments, list):
            raise FormatError('content_corrupt', 'sparse payload needs a segment table')
        delta = []
        for segment in segments:
            if not isinstance(segment, dict):
                raise FormatError('content_corrupt', 'segment is not an object')
            entries = segment.get('entries', {})
            deletes = segment.get('deletes', [])
            if not isinstance(entries, dict) or not all(isinstance(k, str) for k in entries):
                raise FormatError('content_corrupt', 'bad segment entries')
            if not isinstance(deletes, list) or not all(isinstance(k, str) for k in deletes):
                raise FormatError('content_corrupt', 'bad segment deletes')
            # Within one segment every listed entry is assigned first, then
            # every explicit tombstone is applied.
            for key in sorted(entries):
                delta.append(('set', key, entries[key]))
            for key in deletes:
                delta.append(('delete', key))
        return delta
    raise FormatError('unknown_format', repr(fmt))


def apply_delta(state, delta):
    """Apply an ordered delta onto a parent state, returning a new state.

    Missing keys are simply untouched (sparse inheritance); explicit deletes
    remove the key even if an ancestor supplied it; a later set recreates it.
    """
    result = dict(state)
    for op in delta:
        if op[0] == 'set':
            result[op[1]] = op[2]
        else:
            result.pop(op[1], None)
    return result


def convert_legacy_delta(delta):
    """Translate a legacy ordered delta into sparse-segments delta structure.

    Every legacy operation becomes its own segment so the original ordering —
    including delete-then-recreate — is preserved exactly.  The translation
    never collapses an explicit delete into a missing key.
    """
    segments = []
    for op in delta:
        if op[0] == 'set':
            segments.append({'entries': {op[1]: op[2]}, 'deletes': []})
        else:
            segments.append({'entries': {}, 'deletes': [op[1]]})
    return segments


def encode_sparse(version, segments):
    """Serialize a sparse-segments payload deterministically."""
    body = {'format': FORMAT_SPARSE,
            'interpreter': interpreter_id_for(FORMAT_SPARSE, version),
            'version': version, 'segments': segments}
    return json.dumps(body, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False)
