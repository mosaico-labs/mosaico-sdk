use std::fmt::Display;

use mosaico_core::{Error, ErrorKind, Result};

pub(crate) mod base_types;
pub(crate) mod geometry;
pub(crate) mod header;
pub(crate) mod kinematics;
pub(crate) mod roi;
pub(crate) mod time;

pub(crate) fn at(name: impl Display, result: Result<()>) -> Result<()> {
    result.map_err(|error| {
        if error.kind() != ErrorKind::InvalidArgument {
            return error;
        }
        let message = error.to_string();
        Error::invalid_argument(match message.strip_prefix("field '") {
            Some(rest) => format!("field '{name}.{rest}"),
            None => format!("field '{name}': {message}"),
        })
    })
}
