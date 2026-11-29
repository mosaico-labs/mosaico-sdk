use std::error::Error;
use std::fs::File;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_ipc::reader::FileReader;
use arrow_ipc::writer::FileWriter;
use mosaico_core::{Encode, RecordBuilder, record_schema};
use mosaico_ontology::{
    BatteryState, CameraInfo, FrameTransform, MotionState, RobotJoint, StringData,
};

type Run = Box<dyn Fn(&str, &str) -> Result<usize, Box<dyn Error>>>;

fn types() -> Vec<(&'static str, Run)> {
    fn entry<T: Encode>() -> (&'static str, Run) {
        (
            T::TAG,
            Box::new(|input, output| rewrite::<T>(input, output)),
        )
    }
    vec![
        entry::<CameraInfo>(),
        entry::<FrameTransform>(),
        entry::<RobotJoint>(),
        entry::<MotionState>(),
        entry::<BatteryState>(),
        entry::<StringData>(),
    ]
}

fn rewrite<T: Encode>(input: &str, output: &str) -> Result<usize, Box<dyn Error>> {
    let schema = record_schema::<T>();
    let mut writer = FileWriter::try_new(File::create(output)?, &schema)?;
    let mut rows = 0;
    for batch in FileReader::try_new(File::open(input)?, None)? {
        let batch = batch?;
        let columns = T::columns(&batch)?;
        let mut builder = T::Builder::default();
        for row in 0..batch.num_rows() {
            let value = T::from_view(&T::view(&columns, row))?;
            builder.append(&value);
        }
        let timestamps = batch
            .column_by_name("timestamp_ns")
            .and_then(|c| c.as_primitive_opt::<Int64Type>())
            .ok_or("missing timestamp_ns")?;
        let mut arrays: Vec<ArrayRef> = vec![Arc::new(timestamps.clone())];
        arrays.extend(builder.finish());
        writer.write(&RecordBatch::try_new(schema.clone(), arrays)?)?;
        rows += batch.num_rows();
    }
    writer.finish()?;
    Ok(rows)
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, dir] if mode == "schemas" => {
            for (tag, _) in types() {
                let schema = match tag {
                    "CameraInfo" => record_schema::<CameraInfo>(),
                    "FrameTransform" => record_schema::<FrameTransform>(),
                    "RobotJoint" => record_schema::<RobotJoint>(),
                    "MotionState" => record_schema::<MotionState>(),
                    "BatteryState" => record_schema::<BatteryState>(),
                    _ => record_schema::<StringData>(),
                };
                FileWriter::try_new(File::create(format!("{dir}/{tag}.arrow"))?, &schema)?
                    .finish()?;
            }
        }
        [mode, tag, input, output] if mode == "rewrite" => {
            let (_, run) = types()
                .into_iter()
                .find(|(t, _)| t == tag)
                .ok_or("unknown tag")?;
            println!("{}", run(input, output)?);
        }
        _ => return Err("usage: schemas DIR | rewrite TAG IN OUT".into()),
    }
    Ok(())
}
