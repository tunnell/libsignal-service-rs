use futures::{
    channel::{
        mpsc::{self, Sender},
        oneshot,
    },
    prelude::*,
};
use prost::Message;

pub use crate::{
    configuration::ServiceCredentials,
    proto::{
        web_socket_message, Envelope, WebSocketMessage,
        WebSocketRequestMessage, WebSocketResponseMessage,
    },
};

use crate::{
    push_service::ServiceError,
    websocket::{self, SignalWebSocket},
};

/// Handle for acknowledging an envelope back to the Signal server.
///
/// Take this handle out of [`Incoming::Envelope`] and call [`AckHandle::ack`]
/// once the envelope is handled (its message stored, say): the server then
/// removes the envelope from its queue.
///
/// A handle dropped without that answers the server with an error (500): the
/// server keeps the envelope and delivers it again on the next connection, so
/// an envelope whose handling failed or was cut short, by a panic or by its
/// task being dropped (a process ending, an aborted task), isn't lost.  An
/// answer it does need: the server says the queue is empty only once every
/// envelope before is answered, and sends nothing more with 256 unanswered
/// (Signal-Server `WebSocketConnection`), as Signal-Desktop answers 500 too.
#[derive(Debug)]
pub struct AckHandle(
    Option<(
        oneshot::Sender<WebSocketResponseMessage>,
        WebSocketResponseMessage,
    )>,
);

impl AckHandle {
    /// Acknowledge this envelope: the server removes it from its queue.
    pub fn ack(mut self) {
        if let Some((responder, response)) = self.0.take() {
            let _ = responder.send(response);
        }
    }
}

impl Drop for AckHandle {
    fn drop(&mut self) {
        if let Some((responder, response)) = self.0.take() {
            tracing::warn!("envelope dropped unacknowledged; the server will deliver it again");
            let _ = responder.send(WebSocketResponseMessage {
                id: response.id,
                status: Some(500),
                message: Some("Internal Server Error".to_string()),
                ..Default::default()
            });
        }
    }
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum Incoming {
    Envelope { envelope: Envelope, ack: AckHandle },
    QueueEmpty,
}

pub struct MessagePipe {
    ws: SignalWebSocket<websocket::Identified>,
}

impl MessagePipe {
    pub fn from_socket(ws: SignalWebSocket<websocket::Identified>) -> Self {
        MessagePipe { ws }
    }

    /// Return a SignalWebSocket for sending messages and other purposes beyond receiving messages.
    pub fn ws(&self) -> SignalWebSocket<websocket::Identified> {
        self.ws.clone()
    }

    /// Worker task that processes the websocket into Envelopes
    async fn run(
        mut self,
        mut sink: Sender<Result<Incoming, ServiceError>>,
    ) -> Result<(), mpsc::SendError> {
        let mut ws = self.ws.clone();
        let mut stream = ws
            .take_request_stream()
            .expect("web socket request handler not in use");

        while let Some((request, responder)) = stream.next().await {
            // WebsocketConnection::onMessage(ByteString)
            if let Some(env) =
                self.process_request(request, responder).await.transpose()
            {
                sink.send(env).await?;
            } else {
                tracing::trace!("got empty message in websocket");
            }
        }

        ws.return_request_stream(stream);

        Ok(())
    }

    /// Process a single request from the Signal web socket.
    ///
    /// * For **envelope** requests, the response (ack) is pre-built and
    ///   stored in an [`AckHandle`] so the caller can decide when to
    ///   send it.
    /// * For **QueueEmpty** and other requests, the ack is sent
    ///   immediately, matching the old behaviour.
    async fn process_request(
        &mut self,
        request: WebSocketRequestMessage,
        responder: oneshot::Sender<WebSocketResponseMessage>,
    ) -> Result<Option<Incoming>, ServiceError> {
        // Java: MessagePipe::read
        let response = WebSocketResponseMessage::from_request(&request);

        if request.is_signal_service_envelope() {
            // Early returns drop the ack, rejecting the envelope.
            let ack = AckHandle(Some((responder, response)));
            // One that can't be read is answered too, or it holds the queue back.
            let Some(body) = request.body.as_ref() else {
                return Err(ServiceError::InvalidFrame {
                    reason: "request without body.",
                });
            };
            let envelope = match Envelope::decode(body.as_slice()) {
                Ok(envelope) => envelope,
                Err(error) => {
                    return Err(error.into());
                },
            };
            Ok(Some(Incoming::Envelope { envelope, ack }))
        } else if request.is_queue_empty() {
            let _ = responder.send(response);
            Ok(Some(Incoming::QueueEmpty))
        } else {
            // Unknown request type; ack anyway so the server knows
            // we processed it, even though we can't handle it.
            tracing::warn!(
                "Unknown request on message pipe: {} {}",
                request.verb.as_deref().unwrap_or("?"),
                request.path.as_deref().unwrap_or("?"),
            );
            let _ = responder.send(response);
            Ok(None)
        }
    }

    /// Returns a stream of incoming envelopes.
    ///
    /// Envelopes are accompanied by an [`AckHandle`], to acknowledge each
    /// once it is handled; one dropped unacknowledged is delivered again.
    pub fn stream(self) -> impl Stream<Item = Result<Incoming, ServiceError>> {
        let (sink, stream) = mpsc::channel(1);

        let stream = stream.map(Some);
        let runner = self.run(sink).map(|e| {
            tracing::info!("sink was closed: {:?}", e);
            None
        });

        let combined = futures::stream::select(stream, runner.into_stream());
        combined.filter_map(|x| async { x })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        transport::WsFrame,
        websocket::tests::{connect, Server},
    };
    use futures::{
        executor::LocalPool, future::Either, stream::LocalBoxStream,
    };
    use std::time::Duration;

    /// A handle, and what the websocket would send the server for it.
    fn handle() -> (AckHandle, oneshot::Receiver<WebSocketResponseMessage>) {
        let (responder, acked) = oneshot::channel();
        let response = WebSocketResponseMessage {
            status: Some(200),
            ..Default::default()
        };
        (AckHandle(Some((responder, response))), acked)
    }

    /// A receiving task dropped while it handles an envelope, as when a process returns from
    /// `main` or a client aborts its receive task, hasn't handled it: the server must deliver
    /// it again, and hear that it wasn't, so that the queue moves on.
    #[tokio::test]
    async fn a_task_dropped_while_handling_leaves_the_envelope_unacknowledged()
    {
        let (ack, acked) = handle();
        let handling = tokio::spawn(async move {
            let _ack = ack;
            // Storing the message, say.
            futures::future::pending::<()>().await;
        });
        tokio::task::yield_now().await;
        handling.abort();
        assert!(handling.await.unwrap_err().is_cancelled());
        let answer = acked.await.expect("answered");
        assert_eq!(
            answer.status,
            Some(500),
            "acknowledged an envelope that was never handled"
        );
    }

    #[tokio::test]
    async fn ack_acknowledges() {
        let (ack, acked) = handle();
        ack.ack();
        assert_eq!(acked.await.expect("answered").status, Some(200));
    }

    const MESSAGE: &str = "/api/v1/message";
    const QUEUE_EMPTY: &str = "/api/v1/queue/empty";

    type Identified = SignalWebSocket<websocket::Identified>;
    type Items = LocalBoxStream<'static, Result<Incoming, ServiceError>>;

    struct Connection {
        pool: LocalPool,
        server: Server,
        items: Items,
    }

    fn receive() -> (Connection, Identified) {
        let (pool, server, ws) = connect();
        let items = MessagePipe::from_socket(ws.clone()).stream();
        let items = items.boxed_local();
        let connection = Connection {
            pool,
            server,
            items,
        };
        (connection, ws)
    }

    impl Connection {
        fn give(&self, frame: WsFrame) {
            self.server.to_client.try_send(Ok(frame)).unwrap();
        }

        fn request(&self, id: u64, path: &str, body: Option<Vec<u8>>) {
            let message = WebSocketMessage {
                r#type: Some(web_socket_message::Type::Request.into()),
                request: Some(WebSocketRequestMessage {
                    id: Some(id),
                    verb: Some("PUT".into()),
                    path: Some(path.into()),
                    body,
                    ..Default::default()
                }),
                ..Default::default()
            };
            self.give(WsFrame::Binary(message.encode_to_vec()));
        }

        fn envelope(&self, id: u64) {
            let envelope = Envelope {
                timestamp: Some(id),
                ..Default::default()
            };
            self.request(id, MESSAGE, Some(envelope.encode_to_vec()));
        }

        fn close(&self) {
            self.give(WsFrame::Close {
                code: 1001,
                reason: String::new(),
            });
        }

        fn next(&mut self) -> Option<Result<Incoming, ServiceError>> {
            let late = futures_timer::Delay::new(Duration::from_secs(5));
            let next = future::select(self.items.next(), late);
            match self.pool.run_until(next) {
                Either::Left((item, _)) => item,
                Either::Right(_) => panic!("nothing came"),
            }
        }

        fn handle_of(&mut self, id: u64) -> AckHandle {
            match self.next() {
                Some(Ok(Incoming::Envelope { envelope, ack })) => {
                    assert_eq!(envelope.timestamp, Some(id));
                    ack
                },
                other => panic!("envelope {id} expected, got {other:?}"),
            }
        }

        fn sent(&mut self) -> Vec<WebSocketMessage> {
            self.pool.run_until_stalled();
            let frames =
                std::iter::from_fn(|| self.server.from_client.try_recv().ok());
            frames
                .map(|frame| match frame {
                    WsFrame::Binary(frame) => {
                        WebSocketMessage::decode(&frame[..]).unwrap()
                    },
                    other => panic!("unexpected frame {other:?}"),
                })
                .collect()
        }

        fn answers(&mut self) -> Vec<(u64, u32)> {
            let sent = self.sent().into_iter();
            let mut answers: Vec<_> = sent
                .filter_map(|message| message.response)
                .map(|response| (response.id(), response.status()))
                .collect();
            answers.sort();
            answers
        }
    }

    #[test]
    fn every_request_is_answered_once_and_an_envelope_by_its_handle() {
        let (mut connection, _ws) = receive();
        connection.envelope(1);
        connection.request(2, MESSAGE, Some(vec![0xff]));
        connection.request(3, MESSAGE, None);
        connection.request(4, QUEUE_EMPTY, None);
        connection.request(5, "/api/v1/unknown", None);
        connection.envelope(6);

        let first = connection.handle_of(1);
        assert!(matches!(connection.next(), Some(Err(_))));
        assert!(matches!(connection.next(), Some(Err(_))));
        assert!(matches!(connection.next(), Some(Ok(Incoming::QueueEmpty))));
        let last = connection.handle_of(6);
        assert_eq!(
            connection.answers(),
            [(2, 500), (3, 500), (4, 200), (5, 400)]
        );

        first.ack();
        assert_eq!(connection.answers(), [(1, 200)]);
        drop(last);
        assert_eq!(connection.answers(), [(6, 500)]);
    }

    #[test]
    fn what_came_before_a_close_is_handed_out_and_not_answered() {
        let (mut connection, _ws) = receive();
        connection.envelope(1);
        connection.envelope(2);
        connection.request(3, QUEUE_EMPTY, None);
        connection.close();

        let first = connection.handle_of(1);
        let second = connection.handle_of(2);
        assert!(matches!(connection.next(), Some(Ok(Incoming::QueueEmpty))));
        assert!(connection.next().is_none());
        first.ack();
        second.ack();
        assert_eq!(connection.answers(), []);
    }

    #[test]
    fn a_close_is_read_before_an_answer_is_sent() {
        let (mut connection, _ws) = receive();
        connection.envelope(1);
        connection.handle_of(1).ack();
        connection.close();
        assert_eq!(connection.answers(), []);
    }

    #[test]
    fn answers_are_sent_while_a_handle_to_the_websocket_is_left() {
        for (left, answers) in [(true, vec![(1, 200)]), (false, vec![])] {
            let (mut connection, ws) = receive();
            connection.envelope(1);
            let first = connection.handle_of(1);
            connection.items = stream::pending().boxed_local();
            let _ws = left.then_some(ws);
            first.ack();
            assert_eq!(connection.answers(), answers);
        }
    }

    #[test]
    fn a_dropped_stream_leaves_the_connection_open() {
        let (mut connection, mut ws) = receive();
        for id in 1..=3 {
            connection.envelope(id);
        }
        let first = connection.handle_of(1);
        connection.items = stream::pending().boxed_local();
        assert_eq!(connection.answers(), [(2, 500)]);
        first.ack();
        assert_eq!(connection.answers(), [(1, 200)]);

        connection.envelope(4);
        assert_eq!(connection.answers(), []);
        assert!(!ws.is_closed());
        let request = WebSocketRequestMessage {
            id: Some(5),
            ..Default::default()
        };
        connection.pool.run_until(async {
            let _ = ws.request(request).now_or_never();
        });
        let sent = connection.sent().into_iter();
        let requests: Vec<_> =
            sent.filter_map(|m| m.request).map(|r| r.id()).collect();
        assert_eq!(requests, [5]);
    }
}
