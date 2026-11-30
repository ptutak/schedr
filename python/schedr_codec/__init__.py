"""Encoding task values to stored JSON and decoding them back, guided by their annotations.

A package of its own (decision 541), importing neither ``schedr`` nor ``schedr_extension``,
both of which import it: a typed plugin decodes its arguments without loading schedr's DAG API.
"""

from schedr_codec.annotations import TypeModelError
from schedr_codec.codec import decode, decode_any, encode, encode_any, escaped, json_form
from schedr_codec.outcome import Done, Outcome
from schedr_codec.output import CodecError, check_size, encoded_size
from schedr_codec.types import DataclassInstance, Json

__all__ = [
    "CodecError",
    "DataclassInstance",
    "Done",
    "Json",
    "Outcome",
    "TypeModelError",
    "check_size",
    "decode",
    "decode_any",
    "encode",
    "encode_any",
    "encoded_size",
    "escaped",
    "json_form",
]
