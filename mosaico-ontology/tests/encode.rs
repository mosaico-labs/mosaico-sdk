use std::sync::Arc;

use arrow_array::RecordBatch;
use mosaico_core::{Encode, Format, Ontology, RecordBuilder, Result, record_schema};
use mosaico_ontology::{
    Acceleration, BatteryState, CameraInfo, CompressedImage, FrameTransform, Header, Image,
    ImageFormat, Imu, MotionState, Pose, Quaternion, RobotJoint, Roi, StringData, Time, Transform,
    Vector2d, Vector3d, Velocity,
};

fn round_trip<T: Encode + std::fmt::Debug + PartialEq>(values: &[T]) -> Result<()> {
    let mut builder = T::Builder::default();
    for value in values {
        builder.append(value);
    }
    let schema = record_schema::<T>();
    let payload: Vec<_> = (1..schema.fields().len()).collect();
    let payload = Arc::new(schema.project(&payload).unwrap());
    let batch = RecordBatch::try_new(payload, builder.finish()).unwrap();
    assert_eq!(batch.num_rows(), values.len());
    let read = T::columns(&batch)?;
    for (row, value) in values.iter().enumerate() {
        assert_eq!(&T::from_view(&T::view(&read, row))?, value);
    }
    Ok(())
}

fn header(n: u32) -> Header {
    Header {
        timestamp: Some(Time {
            seconds: n as i32,
            nanoseconds: 7,
        }),
        frame_id: Some(format!("frame{n}")),
        sample_counter: Some(n.into()),
    }
}

fn vector(n: f64) -> Vector3d {
    Vector3d {
        x: n,
        y: n + 1.0,
        z: n + 2.0,
        covariance: None,
        covariance_type: None,
        header: None,
    }
}

#[test]
fn imu_round_trip() -> Result<()> {
    let full = Imu {
        header: Some(header(3)),
        acceleration: Vector3d {
            covariance: Some(vec![1.0; 9]),
            covariance_type: Some(2),
            header: Some(Header {
                timestamp: None,
                frame_id: None,
                sample_counter: Some(1),
            }),
            ..vector(1.0)
        },
        angular_velocity: vector(4.0),
        orientation: Some(Quaternion {
            x: 0.0,
            y: 0.0,
            z: 0.0,
            w: 1.0,
            covariance: Some(vec![]),
            covariance_type: None,
            header: None,
        }),
    };
    let bare = Imu {
        header: None,
        acceleration: vector(-1.0),
        angular_velocity: vector(-2.0),
        orientation: None,
    };
    round_trip(&[full.clone(), bare.clone(), full, bare])?;
    round_trip::<Imu>(&[])
}

#[test]
fn image_round_trip() -> Result<()> {
    let image = |n: u8, header| Image {
        header,
        data: vec![n; n as usize],
        format: ImageFormat::Raw,
        width: n.into(),
        height: 1,
        stride: n.into(),
        encoding: "mono8".into(),
        is_bigendian: n.is_multiple_of(2).then_some(true),
    };
    round_trip(&[image(1, None), image(2, Some(header(2))), image(0, None)])?;
    let compressed = |n: u8| CompressedImage {
        header: (n > 1).then(|| header(n.into())),
        data: vec![n; 3],
        format: ImageFormat::Jpeg,
    };
    round_trip(&[compressed(1), compressed(2)])
}

#[test]
fn record_schema_timestamp_first() {
    let schema = record_schema::<Imu>();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        [
            "timestamp_ns",
            "header",
            "acceleration",
            "angular_velocity",
            "orientation"
        ]
    );
    assert!(!schema.field(0).is_nullable());
    assert_eq!(Image::FORMAT, Format::Image);
    assert_eq!(Imu::FORMAT, Format::Default);
}

fn quaternion() -> Quaternion {
    Quaternion {
        x: 0.0,
        y: 0.0,
        z: 0.0,
        w: 1.0,
        covariance: None,
        covariance_type: None,
        header: None,
    }
}

fn plane(n: f64) -> Vector2d {
    Vector2d {
        x: n,
        y: -n,
        covariance: (n > 1.0).then(|| vec![n; 4]),
        covariance_type: None,
        header: None,
    }
}

#[test]
fn camera_info_round_trip() -> Result<()> {
    let camera = |n: u32| CameraInfo {
        header: (n > 1).then(|| header(n)),
        height: 480,
        width: 640 + n,
        distortion_model: "plumb_bob".into(),
        distortion_parameters: vec![0.1; n as usize],
        intrinsic_parameters: [n.into(); 9],
        rectification_parameters: [1.0; 9],
        projection_parameters: [2.0; 12],
        binning: n.is_multiple_of(2).then(|| plane(n.into())),
        roi: (n > 2).then(|| Roi {
            offset: plane(3.0),
            height: 10,
            width: 20,
            do_rectify: Some(true),
        }),
    };
    round_trip(&[camera(0), camera(1), camera(2), camera(3)])
}

#[test]
fn frame_transform_round_trip() -> Result<()> {
    let transform = |n: f64| Transform {
        translation: vector(n),
        rotation: quaternion(),
        target_frame_id: (n > 0.0).then(|| format!("child{n}")),
        covariance: None,
        covariance_type: Some(1),
        header: Some(header(n as u32)),
    };
    let frames = [
        FrameTransform {
            transforms: vec![transform(0.0), transform(1.0)],
        },
        FrameTransform { transforms: vec![] },
        FrameTransform {
            transforms: vec![transform(2.0)],
        },
    ];
    round_trip(&frames)
}

#[test]
fn robot_joint_round_trip() -> Result<()> {
    let joint = |n: usize| RobotJoint {
        header: Some(header(n as u32)),
        names: (0..n).map(|i| format!("joint{i}")).collect(),
        positions: vec![1.0; n],
        velocities: vec![2.0; n],
        efforts: vec![],
    };
    round_trip(&[joint(3), joint(0), joint(1)])
}

#[test]
fn motion_state_round_trip() -> Result<()> {
    let state = |n: f64| MotionState {
        header: Some(header(n as u32)),
        pose: Pose {
            position: vector(n),
            orientation: quaternion(),
            covariance: Some(vec![n; 36]),
            covariance_type: None,
            header: None,
        },
        velocity: Velocity {
            linear: Some(vector(n)),
            angular: None,
            covariance: None,
            covariance_type: None,
            header: None,
        },
        target_frame_id: "base_link".into(),
        acceleration: (n > 0.0).then(|| Acceleration {
            linear: None,
            angular: Some(vector(-n)),
            covariance: None,
            covariance_type: Some(3),
            header: Some(header(1)),
        }),
        covariance: None,
        covariance_type: None,
    };
    round_trip(&[state(0.0), state(1.0)])
}

#[test]
fn battery_state_round_trip() -> Result<()> {
    let battery = |n: u8| BatteryState {
        header: None,
        voltage: 12.5,
        temperature: (n > 0).then_some(30.0),
        current: None,
        charge: Some(1.5),
        capacity: None,
        design_capacity: Some(20.0),
        percentage: 0.5,
        power_supply_status: n,
        power_supply_health: 1,
        power_supply_technology: 2,
        present: n.is_multiple_of(2),
        location: "slot".into(),
        serial_number: String::new(),
        cell_voltage: (n > 0).then(|| vec![3.7; n.into()]),
        cell_temperature: None,
    };
    round_trip(&[battery(0), battery(1), battery(2)])
}

#[test]
fn string_data_round_trip() -> Result<()> {
    let text = |data: &str| StringData { data: data.into() };
    round_trip(&[text("<robot/>"), text(""), text("ciao")])?;
    assert_eq!(StringData::TAG, "String");
    Ok(())
}

fn late() -> Option<Header> {
    Some(Header {
        timestamp: Some(Time {
            seconds: 1,
            nanoseconds: 1_000_000_000,
        }),
        frame_id: None,
        sample_counter: None,
    })
}

fn rejected<T: Encode>(value: &T) -> String {
    let error = value.check().unwrap_err();
    assert_eq!(error.kind(), mosaico_core::ErrorKind::InvalidArgument);
    error.to_string()
}

#[test]
fn check_like_python() {
    let empty = Velocity {
        linear: None,
        angular: None,
        covariance: None,
        covariance_type: None,
        header: None,
    };
    let state = MotionState {
        header: Some(header(1)),
        pose: Pose {
            position: vector(1.0),
            orientation: quaternion(),
            covariance: None,
            covariance_type: None,
            header: None,
        },
        velocity: Velocity {
            linear: Some(vector(1.0)),
            ..empty.clone()
        },
        target_frame_id: "base_link".into(),
        acceleration: None,
        covariance: None,
        covariance_type: None,
    };
    state.check().unwrap();
    let still = MotionState {
        velocity: empty.clone(),
        ..state.clone()
    };
    assert!(rejected(&still).contains("'linear' or 'angular'"));
    let empty_acceleration = MotionState {
        acceleration: Some(Acceleration {
            linear: None,
            angular: None,
            covariance: None,
            covariance_type: None,
            header: None,
        }),
        ..state.clone()
    };
    assert!(rejected(&empty_acceleration).contains("'linear' or 'angular'"));

    let imu = Imu {
        header: Some(header(2)),
        acceleration: vector(1.0),
        angular_velocity: vector(2.0),
        orientation: None,
    };
    imu.check().unwrap();
    assert!(
        rejected(&Imu {
            header: late(),
            ..imu.clone()
        })
        .contains("nanoseconds")
    );
    let nested = Imu {
        acceleration: Vector3d {
            header: late(),
            ..vector(1.0)
        },
        ..imu.clone()
    };
    assert!(rejected(&nested).contains("nanoseconds"));
    let frames = FrameTransform {
        transforms: vec![Transform {
            translation: vector(0.0),
            rotation: Quaternion {
                header: late(),
                ..quaternion()
            },
            target_frame_id: None,
            covariance: None,
            covariance_type: None,
            header: None,
        }],
    };
    assert!(rejected(&frames).contains("nanoseconds"));
    let camera = CameraInfo {
        header: None,
        height: 1,
        width: 1,
        distortion_model: String::new(),
        distortion_parameters: vec![],
        intrinsic_parameters: [0.0; 9],
        rectification_parameters: [0.0; 9],
        projection_parameters: [0.0; 12],
        binning: None,
        roi: Some(Roi {
            offset: Vector2d {
                header: late(),
                ..plane(1.0)
            },
            height: 1,
            width: 1,
            do_rectify: None,
        }),
    };
    assert!(rejected(&camera).contains("nanoseconds"));
    let edge = Header {
        timestamp: Some(Time {
            seconds: 0,
            nanoseconds: 999_999_999,
        }),
        frame_id: None,
        sample_counter: None,
    };
    Imu {
        header: Some(edge),
        ..imu
    }
    .check()
    .unwrap();
}
