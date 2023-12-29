use std::error::Error;

use actix::{
    Actor, Addr, AsyncContext, Handler, Message,
    StreamHandler, WrapFuture,
};
use actix_web_actors::ws::{self, CloseReason};
use awc::error::WsClientError;
use futures::{
    future::{select, FusedFuture},
    SinkExt, Stream, StreamExt, channel::mpsc,
};

pub struct WebsocketProxy {
    target: String,
    chan: Option<mpsc::Sender<ws::Message>>,
}

async fn handle_messages<S>(addr: Addr<WebsocketProxy>, mut incoming: mpsc::Receiver<ws::Message>, target: String)
where
    S: Stream<Item = ws::Message> + FusedFuture + Unpin,
{
    let (_, mut conn) = awc::Client::new().ws(target).connect().await.unwrap();

    loop {
        match select(conn.next(), incoming.next()).await {
            futures::future::Either::Left((msg, _)) => addr.do_send(UpstreamMessage(msg)),
            futures::future::Either::Right((Some(msg), _)) => {
                conn.send(msg).await.expect("error!");
            }
            _ => (),
        }
    }
}

#[derive(Message, Debug)]
#[rtype(result = "()")]
struct UpstreamMessage(Option<Result<ws::Frame, ws::ProtocolError>>);

impl Handler<UpstreamMessage> for WebsocketProxy {
    type Result = ();

    fn handle(&mut self, msg: UpstreamMessage, ctx: &mut Self::Context) -> Self::Result {
        let frame = match msg.0 {
            Some(Ok(frame)) => frame,
            v => panic!("{:?}", v),
        };

        let msg = match frame {
            ws::Frame::Text(t) => ws::Message::Text(t.try_into().unwrap()),
            ws::Frame::Binary(b) => ws::Message::Binary(b),
            ws::Frame::Continuation(c) => ws::Message::Continuation(c),
            ws::Frame::Ping(p) => ws::Message::Ping(p),
            ws::Frame::Pong(p) => ws::Message::Pong(p),
            ws::Frame::Close(r) => ws::Message::Close(r),
        };

        ctx.write_raw(msg)
    }
}

impl WebsocketProxy {
    pub async fn new(target: String) -> Result<Self, WsClientError> {
        Ok(Self { target, chan: None})
    }

    fn on_error<T>(&mut self, t: T, _ctx: &mut <WebsocketProxy as Actor>::Context)
    where
        T: Error,
    {
        let cr = CloseReason {
            code: ws::CloseCode::Error,
            description: Some(t.to_string()),
        };

        // let writer = FramedWrite::new(self.conn, self.conn.codec_ref(), ctx);

        // ctx.spawn(fut.into_actor(self));
        // ctx.close(Some(cr));
    }
}

impl Actor for WebsocketProxy {
    type Context = ws::WebsocketContext<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {}
}

impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for WebsocketProxy {
    fn handle(&mut self, item: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        match item {
            Err(msg) => self.on_error(msg, ctx),
            Ok(msg) => {
                self.chan.map(|mut c| c.send(msg));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use actix::{Actor, StreamHandler};
    use actix_web::{dev::Server, get, web, App, Error, HttpRequest, HttpResponse, HttpServer};
    use actix_web_actors::ws;
    use futures::{SinkExt, StreamExt};

    #[derive(Debug)]
    struct TestActor;

    impl Actor for TestActor {
        type Context = ws::WebsocketContext<Self>;
    }

    impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for TestActor {
        fn handle(
            &mut self,
            item: Result<ws::Message, ws::ProtocolError>,
            ctx: &mut Self::Context,
        ) {
            match item.unwrap() {
                ws::Message::Text(txt) => ctx.text(txt),
                ws::Message::Binary(bin) => ctx.binary(bin),
                ws::Message::Ping(arg) => ctx.pong(&arg),
                ws::Message::Close(reason) => ctx.close(reason),
                _ => (),
            }
        }
    }

    #[get("/")]
    async fn index(req: HttpRequest, stream: web::Payload) -> Result<HttpResponse, Error> {
        ws::start(TestActor, &req, stream)
    }

    fn get_server() -> (Server, u16) {
        let port = portpicker::pick_unused_port().expect("No ports free");
        let server = { HttpServer::new(move || App::new().service(index)) }
            .bind(("0.0.0.0", port))
            .expect("couldn't start server")
            .run();

        (server, port)
    }

    #[actix::test]
    async fn it_works() {
        let (srv, port) = get_server();
        actix::spawn(srv);

        let client = awc::Client::new();
        let (_resp, mut conn) = client
            .ws(format!("ws://localhost:{}", port))
            .connect()
            .await
            .unwrap();

        conn.send(ws::Message::Text("echo.into".into()).into())
            .await
            .unwrap();

        let resp = conn.next().await.unwrap().unwrap();
        assert_eq!(resp, ws::Frame::Text("echo.into".into()));

        let bytes = bytes::Bytes::from_static(&[0x11, 0x22, 0x33, 0x55]);

        conn.send(awc::ws::Message::Binary(bytes.clone()).into())
            .await
            .unwrap();

        let resp = conn.next().await.unwrap().unwrap();
        assert_eq!(resp, ws::Frame::Binary(bytes.clone()));

        conn.send(ws::Message::Ping(bytes.clone()).into())
            .await
            .unwrap();

        let resp = conn.next().await.unwrap().unwrap();
        assert_eq!(resp, ws::Frame::Pong(bytes.clone()));
    }
}
