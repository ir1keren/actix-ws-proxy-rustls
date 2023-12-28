pub fn add(left: usize, right: usize) -> usize {
    left + right
}

#[cfg(test)]
mod tests {
    use std::{sync::OnceLock, thread::sleep, time::Duration};

    use actix::{Actor, Addr, Handler, Message, StreamHandler};
    use actix_web::{
        dev::Server, get, web::{self, Data}, App, Error, HttpRequest, HttpResponse, HttpServer,
    };
    use actix_web_actors::ws::{self, WsResponseBuilder};
    use futures::SinkExt;

    #[derive(Debug, Default)]
    struct TestActor {
        last_msg: Option<ws::Message>,
    }

    impl Actor for TestActor {
        type Context = ws::WebsocketContext<Self>;
    }

    impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for TestActor {
        fn handle(
            &mut self,
            item: Result<ws::Message, ws::ProtocolError>,
            _ctx: &mut Self::Context,
        ) {
            let _ = self.last_msg.insert(item.unwrap());
        }
    }

    #[derive(Message)]
    #[rtype(result = "Option<ws::Message>")]
    struct GetLast;

    impl Handler<GetLast> for TestActor {
        type Result = Option<ws::Message>;

        fn handle(&mut self, _msg: GetLast, _ctx: &mut Self::Context) -> Self::Result {
            self.last_msg.take()
        }
    }

    #[derive(Message)]
    #[rtype(result = "()")]
    struct SendMessage(ws::Message);

    impl Handler<SendMessage> for TestActor {
        type Result = ();

        fn handle(&mut self, msg: SendMessage, ctx: &mut Self::Context) -> Self::Result {
            ctx.write_raw(msg.0);
        }
    }

    #[get("/")]
    async fn index(req: HttpRequest, stream: web::Payload, rc: Data<OnceLock<Addr<TestActor>>>) -> Result<HttpResponse, Error> {
        let (addr, resp) =
            WsResponseBuilder::new(TestActor::default(), &req, stream)
            .start_with_addr()
            .unwrap();
        let _ = rc.set(addr);
        Ok(resp)

    }

    fn get_server() -> (Server, Data<OnceLock<Addr<TestActor>>>, u16) {
        let port = portpicker::pick_unused_port().expect("No ports free");
        let rc: OnceLock<Addr<TestActor>> = Default::default();
        let rc = dbg!(Data::new(rc));

        let server = {
            let rc2 = rc.clone();
            HttpServer::new(move || {
                App::new().service(index).app_data(rc2.clone())
            })
        }
        .bind(("0.0.0.0", port))
        .expect("couldn't start server")
        .run();

        (server, rc, port)
    }

    #[actix::test]
    async fn it_works() {
        let (srv, rc, port) = get_server();
        actix::spawn(srv);

        let client = awc::Client::new();
        let (_resp, mut conn) = client
            .ws(format!("ws://localhost:{}", port))
            .connect()
            .await
            .unwrap();

        conn.send(awc::ws::Message::Text("echo.into".into()).into())
            .await
            .unwrap();

        sleep(Duration::from_millis(100));

        let resp = rc.get().expect("no address found").send(GetLast).await.expect("couldn't retrieve last message");
        assert_eq!(resp, Some(ws::Message::Text("echo.into".into())));

    }
}
