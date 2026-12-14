class MosaicoError(Exception):
    pass


class ConnectError(MosaicoError, ConnectionError):
    pass


class NotFoundError(MosaicoError):
    pass


class SequenceNotFoundError(NotFoundError):
    pass


class TopicNotFoundError(NotFoundError, ValueError):
    pass


class InvalidArgumentError(MosaicoError, ValueError):
    pass


class AlreadyExistsError(MosaicoError):
    pass


class StateError(MosaicoError):
    pass


class PermissionDeniedError(MosaicoError, PermissionError):
    pass


class OntologyMismatchError(MosaicoError):
    pass


class ServerError(MosaicoError):
    pass


class StreamError(MosaicoError):
    pass


class SchemaError(MosaicoError, ValueError):
    pass


class StreamClosedError(MosaicoError, ValueError):
    pass


class QueryTimeoutError(MosaicoError, TimeoutError):
    pass
