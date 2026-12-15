//! Shared Arrow Flight stream driver.

pub mod metadata;
pub mod scripted;

pub use arrow_flight;
pub use tonic;

use arrow_flight::{FlightData, PutResult};
use tonic::{Request, Response, Status, Streaming};

use crate::stream::{run_stream, ObservationSink, ResponsePolicy, ResponseStream};

/// Run one Flight DoPut stream with the requested response capacity.
pub fn run_flight_stream<P, O>(
    inbound: Streaming<FlightData>,
    policy: P,
    observations: O,
    capacity: usize,
) -> Response<ResponseStream<PutResult>>
where
    P: ResponsePolicy<Request = FlightData, Response = PutResult>,
    O: ObservationSink<Request = FlightData>,
{
    run_stream(inbound, policy, observations, capacity)
}

/// Host-specific DoPut setup, including request metadata and per-connection policy.
#[tonic::async_trait]
pub trait FlightHandler: Send + Sync + 'static {
    async fn handle_do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> ::std::result::Result<Response<ResponseStream<PutResult>>, Status>;
}

/// Implement FlightService without wrapping the host's public service type.
#[macro_export]
macro_rules! impl_flight_service {
    ($service:ty) => {
        #[$crate::flight::tonic::async_trait]
        impl $crate::flight::arrow_flight::flight_service_server::FlightService for $service {
            type HandshakeStream =
                $crate::stream::ResponseStream<$crate::flight::arrow_flight::HandshakeResponse>;
            type ListFlightsStream =
                $crate::stream::ResponseStream<$crate::flight::arrow_flight::FlightInfo>;
            type DoGetStream =
                $crate::stream::ResponseStream<$crate::flight::arrow_flight::FlightData>;
            type DoPutStream =
                $crate::stream::ResponseStream<$crate::flight::arrow_flight::PutResult>;
            type DoExchangeStream =
                $crate::stream::ResponseStream<$crate::flight::arrow_flight::FlightData>;
            type DoActionStream =
                $crate::stream::ResponseStream<$crate::flight::arrow_flight::Result>;
            type ListActionsStream =
                $crate::stream::ResponseStream<$crate::flight::arrow_flight::ActionType>;

            async fn handshake(
                &self,
                _: $crate::flight::tonic::Request<
                    $crate::flight::tonic::Streaming<
                        $crate::flight::arrow_flight::HandshakeRequest,
                    >,
                >,
            ) -> ::std::result::Result<
                $crate::flight::tonic::Response<Self::HandshakeStream>,
                $crate::flight::tonic::Status,
            > {
                Err($crate::flight::tonic::Status::unimplemented(
                    "Handshake not implemented",
                ))
            }
            async fn list_flights(
                &self,
                _: $crate::flight::tonic::Request<$crate::flight::arrow_flight::Criteria>,
            ) -> ::std::result::Result<
                $crate::flight::tonic::Response<Self::ListFlightsStream>,
                $crate::flight::tonic::Status,
            > {
                Err($crate::flight::tonic::Status::unimplemented(
                    "ListFlights not implemented",
                ))
            }
            async fn get_flight_info(
                &self,
                _: $crate::flight::tonic::Request<$crate::flight::arrow_flight::FlightDescriptor>,
            ) -> ::std::result::Result<
                $crate::flight::tonic::Response<$crate::flight::arrow_flight::FlightInfo>,
                $crate::flight::tonic::Status,
            > {
                Err($crate::flight::tonic::Status::unimplemented(
                    "GetFlightInfo not implemented",
                ))
            }
            async fn poll_flight_info(
                &self,
                _: $crate::flight::tonic::Request<$crate::flight::arrow_flight::FlightDescriptor>,
            ) -> ::std::result::Result<
                $crate::flight::tonic::Response<$crate::flight::arrow_flight::PollInfo>,
                $crate::flight::tonic::Status,
            > {
                Err($crate::flight::tonic::Status::unimplemented(
                    "PollFlightInfo not implemented",
                ))
            }
            async fn get_schema(
                &self,
                _: $crate::flight::tonic::Request<$crate::flight::arrow_flight::FlightDescriptor>,
            ) -> ::std::result::Result<
                $crate::flight::tonic::Response<$crate::flight::arrow_flight::SchemaResult>,
                $crate::flight::tonic::Status,
            > {
                Err($crate::flight::tonic::Status::unimplemented(
                    "GetSchema not implemented",
                ))
            }
            async fn do_get(
                &self,
                _: $crate::flight::tonic::Request<$crate::flight::arrow_flight::Ticket>,
            ) -> ::std::result::Result<
                $crate::flight::tonic::Response<Self::DoGetStream>,
                $crate::flight::tonic::Status,
            > {
                Err($crate::flight::tonic::Status::unimplemented(
                    "DoGet not implemented",
                ))
            }
            async fn do_put(
                &self,
                request: $crate::flight::tonic::Request<
                    $crate::flight::tonic::Streaming<$crate::flight::arrow_flight::FlightData>,
                >,
            ) -> ::std::result::Result<
                $crate::flight::tonic::Response<Self::DoPutStream>,
                $crate::flight::tonic::Status,
            > {
                $crate::flight::FlightHandler::handle_do_put(self, request).await
            }
            async fn do_exchange(
                &self,
                _: $crate::flight::tonic::Request<
                    $crate::flight::tonic::Streaming<$crate::flight::arrow_flight::FlightData>,
                >,
            ) -> ::std::result::Result<
                $crate::flight::tonic::Response<Self::DoExchangeStream>,
                $crate::flight::tonic::Status,
            > {
                Err($crate::flight::tonic::Status::unimplemented(
                    "DoExchange not implemented",
                ))
            }
            async fn do_action(
                &self,
                _: $crate::flight::tonic::Request<$crate::flight::arrow_flight::Action>,
            ) -> ::std::result::Result<
                $crate::flight::tonic::Response<Self::DoActionStream>,
                $crate::flight::tonic::Status,
            > {
                Err($crate::flight::tonic::Status::unimplemented(
                    "DoAction not implemented",
                ))
            }
            async fn list_actions(
                &self,
                _: $crate::flight::tonic::Request<$crate::flight::arrow_flight::Empty>,
            ) -> ::std::result::Result<
                $crate::flight::tonic::Response<Self::ListActionsStream>,
                $crate::flight::tonic::Status,
            > {
                Err($crate::flight::tonic::Status::unimplemented(
                    "ListActions not implemented",
                ))
            }
        }
    };
}
