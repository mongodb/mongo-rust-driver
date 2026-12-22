pub(crate) mod handshake;

use std::time::{Duration, Instant};

#[cfg(test)]
use crate::options::ClientOptions;
use crate::{
    client::{
        auth::Credential,
        options::{ServerAddress, TlsOptions},
    },
    error::{Error as MongoError, ErrorKind, Result},
    hello::HelloReply,
    options::Socks5Proxy,
    runtime,
    runtime::{AsyncStream, TlsConfig},
    sdam::{topology::TopologySpec, HandshakePhase},
};

use super::{
    conn::{
        pooled::PooledConnection,
        ConnectionGeneration,
        LoadBalancedGeneration,
        PendingConnection,
    },
    Connection,
    PoolGeneration,
};

use super::conn::Unhandshaked;
use handshake::{Handshaker, HandshakerOptions, HelloOutcome};

/// Contains the logic to establish a connection, including handshaking, authenticating, and
/// potentially more.
#[derive(Clone)]
pub(crate) struct ConnectionEstablisher {
    /// Contains the logic for handshaking a connection.
    handshaker: Handshaker,

    /// Cached configuration needed to create TLS connections, if needed.
    tls_config: Option<TlsConfig>,

    connect_timeout: Duration,

    proxy: Option<Socks5Proxy>,

    #[cfg(test)]
    test_patch_reply: Option<fn(&mut HelloReply)>,
}

pub(crate) struct EstablisherOptions {
    handshake_options: HandshakerOptions,
    tls_options: Option<TlsOptions>,
    connect_timeout: Duration,
    #[allow(unused)]
    proxy: Option<Socks5Proxy>,
    #[cfg(test)]
    pub(crate) test_patch_reply: Option<fn(&mut HelloReply)>,
}

impl From<&TopologySpec> for EstablisherOptions {
    fn from(spec: &TopologySpec) -> Self {
        Self {
            handshake_options: HandshakerOptions::from(spec),
            tls_options: spec.options.tls_options(),
            connect_timeout: spec.options.connect_timeout(),
            #[cfg(test)]
            test_patch_reply: None,
            #[cfg(feature = "socks5-proxy")]
            proxy: spec.options.socks5_proxy.clone(),
            #[cfg(not(feature = "socks5-proxy"))]
            proxy: None,
        }
    }
}

#[cfg(test)]
impl From<&ClientOptions> for EstablisherOptions {
    fn from(options: &ClientOptions) -> Self {
        Self::from(&TopologySpec::try_from(options.clone()).unwrap())
    }
}

impl ConnectionEstablisher {
    /// Creates a new ConnectionEstablisher from the given options.
    pub(crate) fn new(options: EstablisherOptions) -> Result<Self> {
        let handshaker = Handshaker::new(options.handshake_options)?;

        let tls_config = if let Some(tls_options) = options.tls_options {
            Some(TlsConfig::new(tls_options)?)
        } else {
            None
        };

        Ok(Self {
            handshaker,
            tls_config,
            connect_timeout: options.connect_timeout,
            #[cfg(test)]
            test_patch_reply: options.test_patch_reply,
            #[cfg(feature = "socks5-proxy")]
            proxy: options.proxy,
            #[cfg(not(feature = "socks5-proxy"))]
            proxy: None,
        })
    }

    async fn make_stream(&self, address: ServerAddress) -> Result<AsyncStream> {
        runtime::timeout(
            self.connect_timeout,
            AsyncStream::connect(address, self.tls_config.as_ref(), self.proxy.as_ref()),
        )
        .await?
    }

    /// Establishes a connection.
    pub(crate) async fn establish_connection(
        &self,
        mut pending_connection: PendingConnection,
        credential: Option<&Credential>,
    ) -> std::result::Result<PooledConnection, Box<EstablishError>> {
        let pool_gen = pending_connection.generation.clone();
        let address = pending_connection.address.clone();
        let cancellation_receiver = pending_connection.cancellation_receiver.take();

        let stream = self
            .make_stream(address.clone())
            .await
            .map_err(|e| EstablishError::pre_hello(e, pool_gen.clone()))?;

        let connection = Connection::<Unhandshaked>::new(
            address,
            stream,
            pending_connection.id,
            pending_connection.time_created,
        );

        // A failure of the hello exchange means no stream description exists: pre-hello.
        #[allow(unused_mut)]
        let mut hello_outcome = self
            .handshaker
            .hello(connection, credential, cancellation_receiver)
            .await
            .map_err(|e| EstablishError::pre_hello(e, pool_gen.clone()))?;
        #[cfg(test)]
        if let Some(patch) = self.test_patch_reply {
            patch(&mut hello_outcome.reply);
        }
        let HelloOutcome {
            conn: connection,
            first_round,
            ..
        } = hello_outcome;

        // If the handshake response had a `serviceId` field, this is a connection to a load
        // balancer and must derive its generation from the service_generations map.
        let generation = match (&pool_gen, connection.stream_description().service_id) {
            (PoolGeneration::Normal(generation), _) => ConnectionGeneration::Normal(*generation),
            (PoolGeneration::LoadBalanced(gen_map), Some(service_id)) => LoadBalancedGeneration {
                generation: *gen_map.get(&service_id).unwrap_or(&0),
                service_id,
            }
            .into(),
            (PoolGeneration::LoadBalanced(_), None) => {
                // The handshake succeeded but there isn't a service id, so return a special error.
                return Err(Box::new(EstablishError::post_hello(
                    ErrorKind::IncompatibleServer {
                        message: "Driver attempted to initialize in load balancing mode, but the \
                                  server does not support this mode."
                            .to_string(),
                    }
                    .into(),
                    ConnectionGeneration::LoadBalanced(None),
                )));
            }
        };

        let mut connection =
            PooledConnection::new(connection, generation, pending_connection.event_emitter);

        // Any failure from here on is post-hello.
        self.handshaker
            .authenticate(&mut connection, credential, first_round)
            .await
            .map_err(|e| EstablishError::post_hello(e, connection.generation))?;

        Ok(connection)
    }

    /// Establishes a monitoring connection.
    pub(crate) async fn establish_monitoring_connection(
        &self,
        address: ServerAddress,
        id: u32,
    ) -> Result<(Connection, HelloReply)> {
        let stream = self.make_stream(address.clone()).await?;
        let connection = Connection::<Unhandshaked>::new(address, stream, id, Instant::now());

        let HelloOutcome { conn, reply, .. } =
            self.handshaker.hello(connection, None, None).await?;

        Ok((conn, reply))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct EstablishError {
    pub(crate) cause: MongoError,
    pub(crate) handshake_phase: HandshakePhase,
}

impl EstablishError {
    fn pre_hello(cause: MongoError, generation: PoolGeneration) -> Self {
        Self {
            cause,
            handshake_phase: HandshakePhase::PreHello { generation },
        }
    }
    fn post_hello(cause: MongoError, generation: ConnectionGeneration) -> Self {
        Self {
            cause,
            handshake_phase: HandshakePhase::PostHello { generation },
        }
    }
}
