import argparse
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from rosbags.highlevel import AnyReader
from rosbags.typesys import Stores, get_typestore

from _data import DATA, HEIGHT, ONTOLOGY, WIDTH
from encoder_ticks import EncoderTicks
from mosaicolabs import (
    IMU,
    ROI,
    CameraInfo,
    Header,
    MotionState,
    Point3d,
    Pose,
    Quaternion,
    RobotJoint,
    Time,
    Transform,
    Vector2d,
    Vector3d,
    Velocity,
)
from mosaicolabs.bridges.ros.data_ontology import BatteryState, FrameTransform

BAGS = Path(__file__).resolve().parents[2] / "mosaico-sdk-rs-draft" / "local" / "assets"
NAMES = ("r2b_galileo_0", "r2b_whitetunnel_0", "r2b_robotarm_0", "r2b_galileo2_0")
FRAMES_BAG = "r2b_galileo2_0"
FRAMES_TOPIC = "/camera/color/image_raw"

parser = argparse.ArgumentParser()
parser.add_argument("--bags", type=Path, default=BAGS)
parser.add_argument("--out", type=Path, default=DATA)
parser.add_argument("--limit", type=int, default=5_000)
parser.add_argument("--frames", type=int, default=64)
args = parser.parse_args()


def header(ros):
    return Header(timestamp=Time(seconds=ros.stamp.sec, nanoseconds=ros.stamp.nanosec), frame_id=ros.frame_id)


def vector(ros, covariance=None):
    covariance = None if covariance is None else covariance.tolist()
    return Vector3d(x=ros.x, y=ros.y, z=ros.z, covariance=covariance)


def quaternion(ros, covariance=None):
    covariance = None if covariance is None else covariance.tolist()
    return Quaternion(x=ros.x, y=ros.y, z=ros.z, w=ros.w, covariance=covariance)


def imu(ros):
    return IMU(
        header=header(ros.header),
        acceleration=vector(ros.linear_acceleration, ros.linear_acceleration_covariance),
        angular_velocity=vector(ros.angular_velocity, ros.angular_velocity_covariance),
        orientation=quaternion(ros.orientation, ros.orientation_covariance),
    )


def motion(ros):
    pose = ros.pose.pose
    twist = ros.twist.twist
    return MotionState(
        header=header(ros.header),
        pose=Pose(
            position=Point3d(x=pose.position.x, y=pose.position.y, z=pose.position.z),
            orientation=quaternion(pose.orientation),
            covariance=ros.pose.covariance.tolist(),
        ),
        velocity=Velocity(
            linear=vector(twist.linear),
            angular=vector(twist.angular),
            covariance=ros.twist.covariance.tolist(),
        ),
        target_frame_id=ros.child_frame_id,
    )


def battery(ros):
    return BatteryState(
        header=header(ros.header),
        voltage=ros.voltage,
        temperature=ros.temperature,
        current=ros.current,
        charge=ros.charge,
        capacity=ros.capacity,
        design_capacity=ros.design_capacity,
        percentage=ros.percentage,
        power_supply_status=ros.power_supply_status,
        power_supply_health=ros.power_supply_health,
        power_supply_technology=ros.power_supply_technology,
        present=ros.present,
        location=ros.location,
        serial_number=ros.serial_number,
        cell_voltage=ros.cell_voltage.tolist(),
        cell_temperature=ros.cell_temperature.tolist(),
    )


def ticks(ros):
    return EncoderTicks(left_ticks=ros.left_ticks, right_ticks=ros.right_ticks, encoder_timestamp=ros.encoder_timestamp)


def joints(ros):
    return RobotJoint(
        header=header(ros.header),
        names=list(ros.name),
        positions=ros.position.tolist(),
        velocities=ros.velocity.tolist(),
        efforts=ros.effort.tolist(),
    )


def tf(ros):
    return FrameTransform(
        transforms=[
            Transform(
                header=header(item.header),
                translation=vector(item.transform.translation),
                rotation=quaternion(item.transform.rotation),
                target_frame_id=item.child_frame_id,
            )
            for item in ros.transforms
        ]
    )


def camera_info(ros):
    return CameraInfo(
        header=header(ros.header),
        height=ros.height,
        width=ros.width,
        distortion_model=ros.distortion_model,
        distortion_parameters=ros.d.tolist(),
        intrinsic_parameters=ros.k.tolist(),
        rectification_parameters=ros.r.tolist(),
        projection_parameters=ros.p.tolist(),
        binning=Vector2d(x=ros.binning_x, y=ros.binning_y),
        roi=ROI(
            offset=Vector2d(x=ros.roi.x_offset, y=ros.roi.y_offset),
            height=ros.roi.height,
            width=ros.roi.width,
            do_rectify=ros.roi.do_rectify,
        ),
    )


CONVERT = {
    "sensor_msgs/msg/Imu": ("imu", imu),
    "nav_msgs/msg/Odometry": ("motion", motion),
    "sensor_msgs/msg/BatteryState": ("battery", battery),
    "isaac_ros_nova_interfaces/msg/EncoderTicks": ("ticks", ticks),
    "sensor_msgs/msg/JointState": ("joints", joints),
    "tf2_msgs/msg/TFMessage": ("tf", tf),
    "sensor_msgs/msg/CameraInfo": ("camera_info", camera_info),
}

objects = {kind: [] for kind, _ in CONVERT.values()}
frames = []
for name in NAMES:
    with AnyReader([args.bags / f"{name}.mcap"], default_typestore=get_typestore(Stores.ROS2_HUMBLE)) as reader:
        connections = [connection for connection in reader.connections if connection.msgtype in CONVERT]
        for connection, _, raw in reader.messages(connections=connections):
            kind, convert = CONVERT[connection.msgtype]
            if len(objects[kind]) < args.limit:
                objects[kind].append(convert(reader.deserialize(raw, connection.msgtype)))
        if name != FRAMES_BAG:
            continue
        cameras = [connection for connection in reader.connections if connection.topic == FRAMES_TOPIC]
        step = max(1, cameras[0].msgcount // args.frames)
        for index, (connection, _, raw) in enumerate(reader.messages(connections=cameras)):
            if index % step or len(frames) == args.frames:
                continue
            image = reader.deserialize(raw, connection.msgtype)
            assert image.encoding == "rgb8" and (image.width, image.height) == (WIDTH, HEIGHT)
            frames.append(np.frombuffer(image.data, dtype=np.uint8).reshape(HEIGHT, WIDTH, 3))

args.out.mkdir(parents=True, exist_ok=True)
for kind, items in objects.items():
    schema = pa.schema(list(ONTOLOGY[kind].__msco_pyarrow_struct__))
    rows = pa.Table.from_pylist([item.model_dump() for item in items], schema=schema)
    pq.write_table(rows, args.out / f"{kind}.parquet")
    print(f"{kind}: {len(items):,} messages")
np.save(args.out / "frames.npy", np.stack(frames))
print(f"frames: {len(frames)} of {WIDTH}x{HEIGHT} rgb8")
print(f"written to {args.out}")
