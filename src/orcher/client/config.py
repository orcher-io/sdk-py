"""Client configuration for ORCHER Python SDK."""

from dataclasses import dataclass, field
from datetime import timedelta

from orcher import _environment
from orcher.encryption import Compression, Encryption, check_compression, check_encryption
from orcher.errors import ConfigurationError

__all__ = [
    "ClientConfig",
]


@dataclass
class ClientConfig:
    """Configuration for ORCHER client connection.

    Attributes:
        server_url: The engine's address (e.g., "http://localhost:50051").
            Defaults to the ORCHER_SERVER_URL environment variable, else
            http://localhost:50051. An empty value counts as not given.
        namespace: Namespace for workflow operations. Defaults to the
            ORCHER_NAMESPACE environment variable, else "default".
        identity: Client identifier. If not set, generated automatically.
        tls_ca_cert_path: Path to a CA certificate PEM file, for a private or
            self-signed authority. Without one the server is verified against
            the system trust store.
        tls_client_cert_path: Path to client certificate PEM file for mTLS.
            Requires tls_client_key_path.
        tls_client_key_path: Path to client key PEM file for mTLS. Requires
            tls_client_cert_path.
        api_key: API key sent with every request, for servers that require one.
            Defaults to the ORCHER_API_KEY environment variable when None or
            blank, as in every Orcher SDK; with the variable unset, no key is
            sent. Never shown by repr.
        no_api_key: True sends no key, also when ORCHER_API_KEY is set, for
            a second engine that must not get the first one's key. Not
            allowed together with api_key.
        encryption: Encrypts every payload this client sends with AES-256-GCM
            and decrypts every payload it receives: workflow inputs and
            results, event payloads, query and update arguments and answers,
            actor calls. The engine never holds the key and stores only
            ciphertext. Every worker must be given the same key. Names, ids,
            task queues, labels, annotations, headers, error messages and
            stack traces are not encrypted. See :class:`orcher.Encryption`.
        compression: ``"gzip"`` compresses every payload this client sends and
            decompresses every payload it receives; workers must be given the
            same. With encryption, payloads are compressed first and then
            encrypted.

    TLS follows the URL scheme: an ``https://`` server_url connects over TLS
    verified against the system trust store, ``http://`` in plaintext. The
    tls_* paths supply a private CA or a client certificate (mTLS).
        connection_timeout: Timeout for establishing a connection (a timedelta).
        request_timeout: Default timeout for requests (a timedelta).
    """

    server_url: str = ""
    namespace: str = ""
    identity: str | None = None
    tls_ca_cert_path: str | None = None
    tls_client_cert_path: str | None = None
    tls_client_key_path: str | None = None
    # Keys are issued out of band, so the environment is the usual way one
    # reaches a process; the worker builder reads the same variable.
    api_key: str | None = field(default=None, repr=False)
    # True sends no key, also when ORCHER_API_KEY is set: for a second engine
    # that must not get the first one's key.
    no_api_key: bool = False
    connection_timeout: timedelta = timedelta(seconds=10)
    request_timeout: timedelta = timedelta(seconds=30)
    encryption: Encryption | None = None
    compression: Compression | None = None

    def __post_init__(self) -> None:
        """Validate configuration."""
        try:
            check_encryption(self.encryption)
            check_compression(self.compression)
        except (TypeError, ValueError) as e:
            raise ConfigurationError(str(e)) from e
        # An empty value counts as not given.
        self.server_url = _environment.server_url(self.server_url)
        self.namespace = _environment.namespace(self.namespace)
        if not self.server_url.startswith(("http://", "https://", "grpc://")):
            raise ConfigurationError.invalid_value(
                "server_url",
                self.server_url,
                "must start with http://, https://, or grpc://",
            )
        if (self.tls_client_cert_path is None) != (self.tls_client_key_path is None):
            raise ConfigurationError.invalid_value(
                "tls_client_cert_path",
                self.tls_client_cert_path,
                "tls_client_cert_path and tls_client_key_path must be set together",
            )
        # None or a blank key counts as not given.
        try:
            self.api_key = _environment.api_key(self.api_key, self.no_api_key)
        except ValueError as e:
            raise ConfigurationError(str(e)) from e
