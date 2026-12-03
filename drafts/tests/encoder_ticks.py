from mosaicolabs import MosaicoField, MosaicoType, Serializable


class EncoderTicks(Serializable):
    left_ticks: MosaicoType.uint32 = MosaicoField(description="Cumulative counts from the left wheel encoder.")
    right_ticks: MosaicoType.uint32 = MosaicoField(description="Cumulative counts from the right wheel encoder.")
    encoder_timestamp: MosaicoType.uint64 = MosaicoField(description="Timestamp of the encoder ticks.")
