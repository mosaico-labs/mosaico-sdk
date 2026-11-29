use std::borrow::Cow;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use arrow_array::{RecordBatch, make_array};
use mosaico_ontology::Pixels;
use pyo3::buffer::PyBuffer;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::arrow::copy::copy;
use crate::arrow::ffi::{RawBatch, import_batch};
use crate::errors::{invalid, to_py};

fn stable<'a>(py: Python<'_>, data: &'a PyBuffer<u8>) -> PyResult<Cow<'a, [u8]>> {
    if !data.is_c_contiguous() {
        return Err(invalid("image data must be a contiguous buffer"));
    }
    if !data.readonly() {
        return Ok(Cow::Owned(data.to_vec(py)?));
    }
    Ok(Cow::Borrowed(unsafe {
        std::slice::from_raw_parts(data.buf_ptr().cast::<u8>(), data.len_bytes())
    }))
}

#[pyfunction]
pub(crate) fn encode_png<'py>(
    py: Python<'py>,
    data: PyBuffer<u8>,
    height: u32,
    stride: u32,
) -> PyResult<Bound<'py, PyBytes>> {
    let bytes = stable(py, &data)?;
    let encoded = py
        .detach(|| {
            mosaico_ontology::encode_png(Pixels {
                data: &bytes,
                height,
                stride,
            })
        })
        .map_err(to_py)?;
    Ok(PyBytes::new(py, &encoded))
}

#[pyfunction]
pub(crate) fn decode_png<'py>(
    py: Python<'py>,
    data: PyBuffer<u8>,
) -> PyResult<Bound<'py, PyBytes>> {
    let bytes = stable(py, &data)?;
    let decoded = py
        .detach(|| mosaico_ontology::decode_png(&bytes))
        .map_err(to_py)?;
    Ok(PyBytes::new(py, &decoded))
}

fn detach(input: &RecordBatch, out: RecordBatch) -> PyResult<RecordBatch> {
    let shared: Vec<bool> = (out.columns().iter().zip(input.columns()))
        .map(|(out, input)| Arc::ptr_eq(out, input))
        .collect();
    if out.num_columns() == input.num_columns() && shared.iter().all(|&same| same) {
        return Ok(out);
    }
    let columns = catch_unwind(AssertUnwindSafe(|| {
        (out.columns().iter().zip(shared))
            .map(|(column, same)| match same {
                true => make_array(copy(&column.to_data())),
                false => column.clone(),
            })
            .collect()
    }))
    .map_err(|_| invalid("cannot copy the record batch: inconsistent Arrow data"))?;
    RecordBatch::try_new(out.schema(), columns).map_err(|e| invalid(e.to_string()))
}

fn transform_batch(
    py: Python<'_>,
    batch: &Bound<'_, PyAny>,
    transform: fn(&RecordBatch) -> mosaico_core::Result<RecordBatch>,
) -> PyResult<RawBatch> {
    let batch = import_batch(batch, None)
        .and_then(|batch| batch.batch())
        .map_err(invalid)?;
    let out = py.detach(|| detach(&batch, transform(&batch).map_err(to_py)?))?;
    Ok(RawBatch::new(out))
}

#[pyfunction]
pub(crate) fn encode_png_batch(py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<RawBatch> {
    transform_batch(py, batch, mosaico_ontology::encode_png_batch)
}

#[pyfunction]
pub(crate) fn decode_png_batch(py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<RawBatch> {
    transform_batch(py, batch, mosaico_ontology::decode_png_batch)
}

#[pyfunction]
pub(crate) fn decode_png_batches(
    py: Python<'_>,
    batches: Vec<Bound<'_, PyAny>>,
) -> PyResult<Vec<RawBatch>> {
    let batches = batches
        .iter()
        .map(|batch| import_batch(batch, None).and_then(|batch| batch.batch()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(invalid)?;
    py.detach(|| {
        let decoded = mosaico_ontology::decode_png_batches(&batches).map_err(to_py)?;
        (batches.iter().zip(decoded))
            .map(|(input, out)| detach(input, out).map(RawBatch::new))
            .collect()
    })
}
