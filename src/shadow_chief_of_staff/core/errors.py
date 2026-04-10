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


class AuthorizationDenied(ScosError):
    pass


class DecisionNotFound(ScosError):
    pass


class StaleDecision(ScosError):
    pass


class DuplicateApproval(ScosError):
    pass


class PolicyBlocked(ScosError):
    pass


class RevalidationFailed(ScosError):
    pass


class ExecutionInProgress(ScosError):
    pass


class AuthenticationError(ScosError):
    pass


class ConfigurationError(ScosError):
    pass
