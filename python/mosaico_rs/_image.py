from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, TypeGuard, cast

import pyarrow as pa
from mosaicolabs import Image, ImageFormat
from typing_extensions import Buffer

from . import _core
from ._errors import InvalidArgumentError
from ._schema import int64_arg

if TYPE_CHECKING:
    import numpy as np

_ENCODABLE = (ImageFormat.PNG, ImageFormat.RAW)
_log = logging.getLogger("mosaicolabs.models.sensors.image")


def _is_buffer(data: object) -> TypeGuard[Buffer]:
    if isinstance(data, Buffer):
        return True
    try:
        memoryview(cast(Buffer, data)).release()
    except TypeError:
        return False
    except (ValueError, BufferError):
        pass
    return True


def _pixel_bytes(data: Buffer | np.ndarray[Any, Any]) -> bytes:
    if isinstance(data, bytes):
        return data
    try:
        return memoryview(cast(Buffer, data)).tobytes()
    except (TypeError, ValueError, BufferError) as e:
        raise InvalidArgumentError(f"image data must be a buffer: {e}") from None


def _values(images: pa.Array | pa.ChunkedArray | Iterable[Any]) -> Iterable[Any]:
    if isinstance(images, (pa.Array, pa.ChunkedArray)):
        return images.to_pylist()
    return images


def encode_png(data: Buffer | np.ndarray[Any, Any], height: int, stride: int) -> bytes:
    return _core.encode_png(_pixel_bytes(data), int64_arg("height", height), int64_arg("stride", stride))


def encode_png_column(images: Iterable[tuple[Buffer | np.ndarray[Any, Any], int, int]]) -> pa.BinaryArray:
    rows = [(_pixel_bytes(data), int64_arg("height", height), int64_arg("stride", stride)) for data, height, stride in images]
    return cast(pa.BinaryArray, pa.record_batch(_core.encode_png_column(rows)).column(0))


def encode_png_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    return pa.record_batch(_core.encode_png_batch(batch))


def decode_png(data: Buffer | np.ndarray[Any, Any]) -> bytes:
    return _core.decode_png(_pixel_bytes(data))


def decode_png_column(images: pa.Array | pa.ChunkedArray | Iterable[Buffer | np.ndarray[Any, Any]]) -> pa.BinaryArray:
    rows = [_pixel_bytes(image) for image in _values(images)]
    return cast(pa.BinaryArray, pa.record_batch(_core.decode_png_column(rows)).column(0))


def decode_png_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    return pa.record_batch(_core.decode_png_batch(batch))


def decode_png_batches(batches: Iterable[pa.RecordBatch]) -> list[pa.RecordBatch]:
    return [pa.record_batch(b) for b in _core.decode_png_batches(list(batches))]


def _target_format(value: ImageFormat | str | None) -> ImageFormat:
    try:
        target = ImageFormat(value or ImageFormat.PNG)
    except ValueError:
        target = None
    if target is None or target not in _ENCODABLE:
        raise InvalidArgumentError(f"invalid image format {value!r}: supported formats are 'png' and 'raw'")
    return target


def image_from_linear_pixels(
    data: Buffer | np.ndarray[Any, Any] | Iterable[int],
    stride: int,
    height: int,
    width: int,
    encoding: str,
    is_bigendian: bool | None = None,
    format: ImageFormat | str | None = ImageFormat.PNG,
) -> Image:
    target = _target_format(format)
    height = int64_arg("height", height)
    stride = int64_arg("stride", stride)
    pixels = _pixel_bytes(data) if _is_buffer(data) else bytes(data)
    if target is ImageFormat.PNG and height * stride == 0 and not pixels:
        target = ImageFormat.RAW
    payload = pixels
    if target is ImageFormat.PNG:
        try:
            payload = _core.encode_png(pixels, height, stride)
        except InvalidArgumentError as e:
            _log.warning(f"Encoding failed ('{e}'). Falling back to RAW.")
            target = ImageFormat.RAW
    return Image(
        data=payload,
        format=target,
        width=width,
        height=height,
        stride=stride,
        is_bigendian=is_bigendian,
        encoding=encoding,
    )
