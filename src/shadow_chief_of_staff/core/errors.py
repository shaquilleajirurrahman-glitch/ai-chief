class ScosError(Exception):
    pass


class EventNotFound(ScosError):
    pass


class UnknownAdapter(ScosError):
    pass


class InvalidPayload(ScosError):
    pass


class InvalidTransition(ScosError):
    pass


class InvalidSignature(ScosError):
    pass
