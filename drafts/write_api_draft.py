from mosaico_rs import Message, MosaicoClient
from mosaicolabs import IMU, CompressedImage, ImageFormat, Vector3d
from PIL import Image

with MosaicoClient.connect("localhost", 6726) as client:
    if client.sequence_exists("mission_alpha"):
        client.sequence_delete("mission_alpha")

    frame = CompressedImage.from_image(Image.new("RGB", (640, 480)), format=ImageFormat.JPEG)
    with client.sequence_create("mission_alpha", {"vehicle": "rover_1"}) as seq:
        imu = seq.topic_create("/front/imu", {"rate_hz": 100}, IMU)
        cam = seq.topic_create("/front/camera", {"rate_hz": 10}, CompressedImage)
        for i in range(1000):
            t = 1_700_000_000_000_000_000 + i * 10**7
            data = IMU(acceleration=Vector3d(x=0.0, y=0.0, z=9.81), angular_velocity=Vector3d(x=0.0, y=0.0, z=0.1))
            imu.push(Message(timestamp_ns=t, data=data))
            if i % 10 == 0:
                cam.push(Message(timestamp_ns=t, data=frame))

    src = client.topic_handler("mission_alpha", "/front/imu", ontology_type=IMU)
    with client.sequence_handler("mission_alpha").update() as seq:
        rear = seq.topic_create("/rear/imu", {}, IMU)
        for rb in src.get_batch_streamer():
            rear.push_batch(rb["timestamp_ns"], rb.drop_columns(["timestamp_ns"]))

        copy = seq.topic_create("/copy/imu", {}, IMU)
        copy.push_stream(src.get_batch_streamer())
