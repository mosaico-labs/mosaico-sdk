use std::fmt::Debug;
use std::time::{SystemTime, UNIX_EPOCH};

use mosaico_core::{
    ConnectOptions, Encode, MosaicoClient, SequenceWriter, SessionLevelErrorPolicy,
    TopicLevelErrorPolicy,
};
use mosaico_ontology::{
    BatteryState, CameraInfo, FrameTransform, MotionState, Pose, Quaternion, RobotJoint, Roi,
    StringData, Transform, Vector2d, Vector3d, Velocity,
};

const T0: i64 = 1_700_000_000_000_000_000;
const ROWS: usize = 300;

async fn client() -> Option<MosaicoClient> {
    let port = std::env::var("MOSAICO_PORT").ok()?.parse().ok()?;
    Some(
        MosaicoClient::connect(ConnectOptions::new("localhost", port))
            .await
            .expect("mosaicod reachable on MOSAICO_PORT"),
    )
}

fn vector(x: f64) -> Vector3d {
    Vector3d {
        x,
        y: 1.0,
        z: 2.0,
        covariance: None,
        covariance_type: None,
        header: None,
    }
}

fn quaternion() -> Quaternion {
    Quaternion {
        x: 0.0,
        y: 0.0,
        z: 0.0,
        w: 1.0,
        covariance: Some(vec![0.5; 9]),
        covariance_type: None,
        header: None,
    }
}

fn plane(x: f64) -> Vector2d {
    Vector2d {
        x,
        y: 0.0,
        covariance: None,
        covariance_type: None,
        header: None,
    }
}

fn camera(i: usize) -> CameraInfo {
    CameraInfo {
        header: None,
        height: 480,
        width: i as u32,
        distortion_model: "plumb_bob".into(),
        distortion_parameters: vec![0.1; i % 6],
        intrinsic_parameters: [i as f64; 9],
        rectification_parameters: [1.0; 9],
        projection_parameters: [2.0; 12],
        binning: i.is_multiple_of(2).then(|| plane(1.0)),
        roi: i.is_multiple_of(3).then(|| Roi {
            offset: plane(i as f64),
            height: 1,
            width: 2,
            do_rectify: None,
        }),
    }
}

fn frames(i: usize) -> FrameTransform {
    let transform = |k: usize| Transform {
        translation: vector(k as f64),
        rotation: quaternion(),
        target_frame_id: Some(format!("child{k}")),
        covariance: None,
        covariance_type: None,
        header: None,
    };
    FrameTransform {
        transforms: (0..i % 4).map(transform).collect(),
    }
}

fn joint(i: usize) -> RobotJoint {
    RobotJoint {
        header: None,
        names: (0..i % 5).map(|k| format!("j{k}")).collect(),
        positions: vec![i as f64; i % 5],
        velocities: vec![0.0; i % 5],
        efforts: vec![],
    }
}

fn motion(i: usize) -> MotionState {
    MotionState {
        header: None,
        pose: Pose {
            position: vector(i as f64),
            orientation: quaternion(),
            covariance: None,
            covariance_type: None,
            header: None,
        },
        velocity: Velocity {
            linear: Some(vector(1.0)),
            angular: i.is_multiple_of(2).then(|| vector(2.0)),
            covariance: None,
            covariance_type: None,
            header: None,
        },
        target_frame_id: "base_link".into(),
        acceleration: None,
        covariance: None,
        covariance_type: Some(1),
    }
}

fn battery(i: usize) -> BatteryState {
    BatteryState {
        header: None,
        voltage: i as f32,
        temperature: None,
        current: Some(1.0),
        charge: None,
        capacity: None,
        design_capacity: None,
        percentage: 0.5,
        power_supply_status: 1,
        power_supply_health: 2,
        power_supply_technology: 3,
        present: true,
        location: "slot".into(),
        serial_number: format!("sn{i}"),
        cell_voltage: Some(vec![3.7; i % 3]),
        cell_temperature: None,
    }
}

fn text(i: usize) -> StringData {
    StringData {
        data: "x".repeat(i % 7),
    }
}

async fn write<T: Encode>(writer: &mut SequenceWriter, make: fn(usize) -> T) {
    let topic = writer
        .topic_create_for::<T>(&format!("/{}", T::TAG), None, TopicLevelErrorPolicy::Raise)
        .await
        .unwrap();
    for i in 0..ROWS {
        topic.push(T0 + i as i64, &make(i)).await.unwrap();
    }
}

async fn check<T: Encode + PartialEq + Debug>(
    client: &MosaicoClient,
    name: &str,
    make: fn(usize) -> T,
) {
    let seq = client.sequence_handler(name).await.unwrap();
    let topic = seq.topic_handler(&format!("/{}", T::TAG)).unwrap();
    assert_eq!(topic.ontology_tag(), T::TAG);
    let mut stream = topic.get_data_streamer::<T>(..).await.unwrap();
    let mut rows = 0;
    while let Some(msg) = stream.next().await.unwrap() {
        assert_eq!(msg.timestamp_ns.as_ns(), T0 + rows as i64);
        assert_eq!(msg.to_model().unwrap(), make(rows), "{} row {rows}", T::TAG);
        rows += 1;
    }
    assert_eq!(rows, ROWS);
}

#[tokio::test(flavor = "multi_thread")]
async fn typed_push_read() {
    let Some(client) = client().await else {
        return;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("rust_e2e_types_{nanos}");
    let mut writer = client
        .sequence_create(&name, None, SessionLevelErrorPolicy::Delete)
        .await
        .unwrap();
    write(&mut writer, camera).await;
    write(&mut writer, frames).await;
    write(&mut writer, joint).await;
    write(&mut writer, motion).await;
    write(&mut writer, battery).await;
    write(&mut writer, text).await;
    writer.finish().await.unwrap();

    check(&client, &name, camera).await;
    check(&client, &name, frames).await;
    check(&client, &name, joint).await;
    check(&client, &name, motion).await;
    check(&client, &name, battery).await;
    check(&client, &name, text).await;
    client.sequence_delete(&name).await.unwrap();
}
