

class AuthExpiredError(ConnectionError):

    def __str__(self):
        return "The authorization has been expired"


class BaseUnauthError(ConnectionError):

    def __str__(self):
        return "The base has not been authorized"


class ScaleDBAPIError(ConnectionError):

    def __init__(self, message, status_code=None):
        super().__init__(message)
        self.status_code = status_code


class BaseInitError(ConnectionError):
    """Raised by ``Account.get_base`` when it cannot resolve a usable
    credential for the base's app endpoints — either the access-token probe is
    indeterminate, or the legacy script api token could not be fetched. The
    error is retryable: calling ``get_base`` again once the server is healthy
    is expected to succeed.
    """

    def __init__(self, message):
        super().__init__(message)
