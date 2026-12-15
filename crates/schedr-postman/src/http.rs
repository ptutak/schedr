//! The mailbox calls over HTTP: a deployment's mailbox port, with the postman's certificate
//! (`[tls]`, app mode), its token, or neither (in a mesh).

use reqwest::StatusCode;
use schedr_api::auth::POSTMAN_TOKEN_HEADER;
use schedr_api::messages::{
    ACK_PATH, AckRequest, Acked, Delivered, Delivery, INBOX_PATH, LISTENING_PATH, LeaseHeld,
    ListeningView, OUTBOX_PATH, PostmanReport, REPORT_PATH, REPORTS_PATH,
};
use schedr_api::parcels::{self, InAnswers, InDelivery, OutBatch, Receipts, ReceiptsKept};

use crate::round::{Fetched, Listened, Mailbox, Target};

/// Who this postman is on each fetch (decision note 80).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Introduction {
    /// `[postman] id`.
    pub postman: String,
    /// This copy's UUID.
    pub copy: String,
    /// `[postman] federation`.
    pub federation: String,
    /// This build's version.
    pub version: String,
}

/// How long a mailbox call waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timeouts {
    /// To connect.
    pub connect: std::time::Duration,
    /// For the whole request.
    pub request: std::time::Duration,
}

/// Mailboxes over HTTP; over `https://` with the postman's certificate, the client rebuilt when
/// the certificate files change.
#[derive(Debug)]
pub struct HttpMailbox {
    timeouts: Timeouts,
    tls: Option<schedr_tls::Tls>,
    client: std::sync::Mutex<(u64, reqwest::Client)>,
    introduction: Introduction,
}

impl HttpMailbox {
    /// Mailboxes reached within `timeouts`, presenting `tls`'s certificate where given,
    /// introducing itself as `introduction`.
    #[must_use]
    pub fn new(
        timeouts: Timeouts,
        tls: Option<schedr_tls::Tls>,
        introduction: Introduction,
    ) -> Self {
        let generation = tls.as_ref().map_or(0, schedr_tls::Tls::generation);
        let client = build(timeouts, tls.as_ref());
        Self {
            timeouts,
            tls,
            client: std::sync::Mutex::new((generation, client)),
            introduction,
        }
    }

    /// The client, built again when the certificate changed since.
    fn client(&self) -> reqwest::Client {
        let mut held = self
            .client
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(tls) = &self.tls
            && tls.generation() != held.0
        {
            *held = (tls.generation(), build(self.timeouts, Some(tls)));
        }
        held.1.clone()
    }

    fn request(
        &self,
        method: reqwest::Method,
        target: &Target,
        path: &str,
    ) -> reqwest::RequestBuilder {
        let url = format!("{}{path}", target.url.trim_end_matches('/'));
        let request = self.client().request(method, url);
        match &target.token {
            Some(token) => request.header(POSTMAN_TOKEN_HEADER, token.current().0.as_str()),
            None => request,
        }
    }
}

/// A client within `timeouts`, following no redirect (the token would go there too), with
/// `tls`'s certificate where given.
fn build(timeouts: Timeouts, tls: Option<&schedr_tls::Tls>) -> reqwest::Client {
    let builder = reqwest::Client::builder()
        .connect_timeout(timeouts.connect)
        .timeout(timeouts.request)
        .redirect(reqwest::redirect::Policy::none());
    let builder = match tls {
        Some(tls) => builder.tls_backend_preconfigured((*tls.api_client()).clone()),
        None => builder,
    };
    builder
        .build()
        .expect("the HTTP client builds with its timeouts and TLS configuration")
}

impl HttpMailbox {
    /// The reports `target` keeps of this postman's copies (decision note 97), for its view.
    ///
    /// # Errors
    ///
    /// What failed, the call or its answer.
    pub async fn reports(
        &self,
        target: &Target,
    ) -> Result<Vec<schedr_api::views::PostmanReportView>, String> {
        let response = self
            .request(reqwest::Method::GET, target, REPORTS_PATH)
            .query(&[("postman", self.introduction.postman.as_str())])
            .send()
            .await
            .map_err(|e| failed(&e))?;
        answered(response).await
    }

    /// The reports of the first of `targets`, in order, whose answer is `current`; none when
    /// none is.
    pub async fn first_reports(
        &self,
        targets: &[&Target],
        current: impl Fn(&[schedr_api::views::PostmanReportView]) -> bool,
    ) -> Option<Vec<schedr_api::views::PostmanReportView>> {
        for target in targets {
            match self.reports(target).await {
                Ok(reports) if current(&reports) => return Some(reports),
                Ok(_) => tracing::debug!(deployment = %target.name,
                    "its copies' reports there don't hold this copy's latest: the next \
                     deployment asked"),
                Err(error) => tracing::debug!(deployment = %target.name, %error,
                    "its copies' reports can't be read there: the next deployment asked"),
            }
        }
        None
    }
}

/// A call that failed, said in fixed words naming only its kind: what it says goes on to the
/// view the federated postman UI shows across federations (`messages/postman-ui/view`: never
/// an address), and a cause's text may name one (a URL; a TLS error, the host its certificate
/// was checked against; agy's reviews of M5.4g). The whole error goes to the debug log, here.
fn failed(error: &reqwest::Error) -> String {
    let mut causes = Vec::new();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        causes.push(cause.to_string());
        source = cause.source();
    }
    tracing::debug!(%error, causes = ?causes, "a mailbox call failed");
    let refused = std::iter::successors(std::error::Error::source(error), |c| c.source())
        .filter_map(|c| c.downcast_ref::<std::io::Error>())
        .any(|io| io.kind() == std::io::ErrorKind::ConnectionRefused);
    let named = |words: &[&str]| {
        causes
            .iter()
            .any(|c| words.iter().any(|w| c.to_lowercase().contains(w)))
    };
    let why = if error.is_timeout() {
        "timed out"
    } else if refused {
        "connection refused"
    } else if named(&["certificate", "tls", "handshake"]) {
        "the TLS handshake failed (the debug log says why)"
    } else if named(&["dns"]) {
        "its name doesn't resolve"
    } else if error.is_connect() {
        "can't connect (the debug log says why)"
    } else if error.is_decode() {
        "its answer doesn't read"
    } else if error.is_body() {
        "its answer broke off"
    } else {
        "the call failed (the debug log says why)"
    };
    format!("error sending request: {why}")
}

/// A response not 2xx, as an error naming its status only: its body, the deployment's words
/// or a proxy's page in front of it, goes to the debug log, as it may name an address (a
/// proxy's upstream; Codex's review of M5.4g) and the error goes on to the view.
async fn refused(response: reqwest::Response) -> String {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    let said: String = body.chars().take(300).collect();
    tracing::debug!(%status, body = %said, "a mailbox call was refused");
    format!("{status} (the debug log has its answer)")
}

impl Mailbox for HttpMailbox {
    async fn fetch(&self, target: &Target) -> Result<Fetched, String> {
        let me = &self.introduction;
        let response = self
            .request(reqwest::Method::GET, target, OUTBOX_PATH)
            .query(&[
                ("postman", me.postman.as_str()),
                ("copy", me.copy.as_str()),
                ("federation", me.federation.as_str()),
                ("version", me.version.as_str()),
            ])
            .send()
            .await
            .map_err(|e| failed(&e))?;
        match response.status() {
            StatusCode::OK => response
                .json()
                .await
                .map(Fetched::Batch)
                .map_err(|e| failed(&e)),
            StatusCode::CONFLICT => response
                .json::<LeaseHeld>()
                .await
                .map(Fetched::Held)
                .map_err(|e| failed(&e)),
            _ => Err(refused(response).await),
        }
    }

    async fn listening(&self, target: &Target, tag: Option<&str>) -> Result<Listened, String> {
        let mut request = self.request(reqwest::Method::GET, target, LISTENING_PATH);
        if let Some(tag) = tag {
            request = request.header(reqwest::header::IF_NONE_MATCH, tag);
        }
        let response = request.send().await.map_err(|e| failed(&e))?;
        match response.status() {
            // Unchanged only since a tag it gave (agy's second review of M5.4d).
            StatusCode::NOT_MODIFIED if tag.is_some() => Ok(Listened::Unchanged),
            StatusCode::OK => {
                let tag = response
                    .headers()
                    .get(reqwest::header::ETAG)
                    .and_then(|t| t.to_str().ok())
                    .map(str::to_owned);
                let view: ListeningView = response.json().await.map_err(|e| failed(&e))?;
                Ok(Listened::Changed(view, tag))
            }
            _ => Err(refused(response).await),
        }
    }

    async fn deliver(&self, target: &Target, delivery: &Delivery) -> Result<(), String> {
        let response = self
            .request(reqwest::Method::POST, target, INBOX_PATH)
            .json(delivery)
            .send()
            .await
            .map_err(|e| failed(&e))?;
        answered::<Delivered>(response).await.map(|_| ())
    }

    async fn ack(&self, target: &Target, ids: &[String], unheard: &[String]) -> Result<(), String> {
        let response = self
            .request(reqwest::Method::POST, target, ACK_PATH)
            .json(&AckRequest {
                ids: ids.to_vec(),
                unheard: unheard.to_vec(),
            })
            .send()
            .await
            .map_err(|e| failed(&e))?;
        answered::<Acked>(response).await.map(|_| ())
    }

    async fn parcels_out(&self, target: &Target) -> Result<OutBatch, String> {
        let me = &self.introduction;
        let response = self
            .request(reqwest::Method::GET, target, parcels::OUT_PATH)
            .query(&[
                ("postman", me.postman.as_str()),
                ("copy", me.copy.as_str()),
                ("federation", me.federation.as_str()),
                ("version", me.version.as_str()),
            ])
            .send()
            .await
            .map_err(|e| failed(&e))?;
        answered::<OutBatch>(response).await
    }

    async fn parcels_in(
        &self,
        target: &Target,
        delivery: &InDelivery,
    ) -> Result<InAnswers, String> {
        let response = self
            .request(reqwest::Method::POST, target, parcels::IN_PATH)
            .json(delivery)
            .send()
            .await
            .map_err(|e| failed(&e))?;
        let answers = answered::<InAnswers>(response).await?;
        // An answer per item, in order, or none counts (the mailbox's own answer only).
        if answers.answers.len() == delivery.items.len() {
            Ok(answers)
        } else {
            Err(format!(
                "{} answers to {} items: not the mailbox's answer",
                answers.answers.len(),
                delivery.items.len()
            ))
        }
    }

    async fn parcels_receipts(&self, target: &Target, receipts: &Receipts) -> Result<(), String> {
        let response = self
            .request(reqwest::Method::POST, target, parcels::RECEIPTS_PATH)
            .json(receipts)
            .send()
            .await
            .map_err(|e| failed(&e))?;
        answered::<ReceiptsKept>(response).await.map(|_| ())
    }

    async fn report(&self, target: &Target, report: &PostmanReport) -> Result<(), String> {
        let me = &self.introduction;
        let response = self
            .request(reqwest::Method::POST, target, REPORT_PATH)
            .query(&[
                ("postman", me.postman.as_str()),
                ("copy", me.copy.as_str()),
                ("federation", me.federation.as_str()),
                ("version", me.version.as_str()),
            ])
            .json(report)
            .send()
            .await
            .map_err(|e| failed(&e))?;
        // The mailbox's own answer only: a proxy's 200 page isn't one.
        if response.status() == StatusCode::NO_CONTENT {
            Ok(())
        } else {
            Err(refused(response).await)
        }
    }
}

/// The mailbox's own answer: `200` with its JSON. Any other `2xx`, or a body that isn't its
/// answer (a proxy's page), is an error: a delivery or an ack counts only when the mailbox
/// said so (agy's review of M5.4d).
async fn answered<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
) -> Result<T, String> {
    if response.status() != StatusCode::OK {
        return Err(refused(response).await);
    }
    response
        .json::<T>()
        .await
        .map_err(|e| format!("200 without the mailbox's answer: {}", failed(&e)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::routing::post;
    use schedr_api::messages::{Delivered, Delivery};

    use super::*;

    /// A server on a free port answering its first request with `answer`, as raw bytes, then
    /// closing.
    async fn raw_answer(answer: &'static [u8]) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut request).await;
            let _ = tokio::io::AsyncWriteExt::write_all(&mut socket, answer).await;
        });
        format!("http://{address}/")
    }

    /// B357: an answer that doesn't read, and a call cut off while its request is sent, are
    /// each said in their own words, whichever a test's timing would give.
    #[tokio::test]
    async fn an_answer_that_doesnt_read_and_a_call_cut_off_say_which() {
        let client = reqwest::Client::new();
        let garbled = raw_answer(
            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 5\r\n\r\nnot j",
        )
        .await;
        let response = client.get(&garbled).send().await.unwrap();
        let error = response.json::<serde_json::Value>().await.unwrap_err();
        assert_eq!(
            failed(&error),
            "error sending request: its answer doesn't read"
        );
        // The server closes after the request's first bytes, its large body still being sent.
        let closing = raw_answer(b"").await;
        let error = client
            .post(&closing)
            .body(vec![b'x'; 8 << 20])
            .send()
            .await
            .unwrap_err();
        assert_eq!(
            failed(&error),
            "error sending request: the call failed (the debug log says why)"
        );
    }

    /// A mailbox stand-in on a free port: `/inbox` answers with `inbox`, `/outbox/ack` with
    /// `ack`, each a status and a body; the token each call sent is kept.
    async fn serve(
        inbox: (u16, &'static str),
        ack: (u16, &'static str),
    ) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        let tokens = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = tokens.clone();
        let answer = move |(status, body): (u16, &'static str)| {
            let seen = seen.clone();
            move |headers: axum::http::HeaderMap| async move {
                if let Some(token) = headers.get(POSTMAN_TOKEN_HEADER) {
                    seen.lock()
                        .unwrap()
                        .push(token.to_str().unwrap().to_owned());
                }
                (
                    axum::http::StatusCode::from_u16(status).unwrap(),
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    body,
                )
            }
        };
        let app = axum::Router::new()
            .route(INBOX_PATH, post(answer(inbox)))
            .route(parcels::IN_PATH, post(answer(inbox)))
            .route(ACK_PATH, post(answer(ack)))
            .route(
                LISTENING_PATH,
                axum::routing::get(|| async { axum::http::StatusCode::NOT_MODIFIED }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, tokens)
    }

    fn mailbox() -> HttpMailbox {
        mailbox_within(std::time::Duration::from_secs(5))
    }

    fn mailbox_within(wait: std::time::Duration) -> HttpMailbox {
        HttpMailbox::new(
            Timeouts {
                connect: wait,
                request: wait,
            },
            None,
            Introduction {
                postman: "p1".to_owned(),
                copy: "00000000-0000-4000-8000-00000000000a".to_owned(),
                federation: "acme".to_owned(),
                version: "test".to_owned(),
            },
        )
    }

    fn target(url: String) -> Target {
        Target {
            name: "us".to_owned(),
            url,
            token: Some(Arc::new(schedr_api::auth::Followed::fixed(
                "a-postman-token-long-enough".to_owned(),
            ))),
        }
    }

    /// agy's review of M5.4g: a deployment that can't be reached is said without its address,
    /// which would otherwise reach the federated postman UI through the view; why stays.
    #[tokio::test]
    async fn a_failed_call_never_says_the_deployments_address() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let us = target(format!("http://{address}"));
        let mailbox = mailbox_within(std::time::Duration::from_millis(500));
        let fetched = mailbox.fetch(&us).await.err().unwrap();
        let heard = mailbox.listening(&us, None).await.err().unwrap();
        let reports = mailbox.reports(&us).await.err().unwrap();
        for said in [&fetched, &heard, &reports] {
            assert!(!said.contains("127.0.0.1"), "{said}");
            assert!(!said.contains(&address.port().to_string()), "{said}");
            // Why: refused, or timed out where a firewall drops it.
            assert!(said.starts_with("error sending request: "), "{said}");
        }
    }

    /// Codex's review of M5.4g: a refusal is said by its status only: its body, a proxy's page
    /// naming its upstream, goes to the debug log, never on to the view.
    #[tokio::test]
    async fn a_refusal_never_says_what_a_proxy_answered() {
        let page = r#"{"error": "upstream http://orders.internal:8123 is unavailable"}"#;
        let (url, _) = serve((200, "{}"), (502, page)).await;
        let said = mailbox()
            .ack(&target(url), &["1".to_owned()], &[])
            .await
            .err()
            .unwrap();
        assert!(!said.contains("orders.internal"), "{said}");
        assert!(said.starts_with("502 Bad Gateway"), "{said}");
    }

    /// agy's second review of M5.4g: a deployment whose certificate names another host is said
    /// without that host (a TLS error's text names it).
    #[tokio::test]
    async fn a_refused_certificate_never_says_the_host() {
        use schedr_tls::testing::TestCa;
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::new("test-ca");
        let names = schedr_tls::RoleNames::new("schedr-worker", "schedr-ui", "postman");
        let server = schedr_tls::Tls::load(
            ca.write(dir.path(), "server", &["secret-internal.corp.local"]),
            &names,
        )
        .unwrap();
        let client =
            schedr_tls::Tls::load(ca.write(dir.path(), "postman", &["postman"]), &names).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let incoming = schedr_tls::incoming(
            listener,
            Some(server),
            schedr_tls::Protocol::Postman,
            std::time::Duration::from_millis(50),
        )
        .unwrap();
        let app = axum::Router::new().route("/listening", axum::routing::get(|| async { "ok" }));
        let serving = tokio::spawn(async move { axum::serve(incoming, app).await });
        let mailbox = HttpMailbox::new(
            Timeouts {
                connect: std::time::Duration::from_secs(5),
                request: std::time::Duration::from_secs(5),
            },
            Some(client),
            mailbox().introduction,
        );
        let us = Target {
            name: "us".to_owned(),
            url: format!("https://{address}"),
            token: None,
        };
        let said = mailbox.listening(&us, None).await.err().unwrap();
        serving.abort();
        assert!(
            !said.contains("127.0.0.1") && !said.contains("secret-internal"),
            "{said}"
        );
        assert!(said.contains("TLS handshake failed"), "{said}");
    }

    /// agy's second review of M5.4d: a 304 to a call that gave no tag is no answer.
    #[tokio::test]
    async fn a_304_without_a_tag_given_is_no_answer() {
        let (url, _) = serve((200, "{}"), (200, "{}")).await;
        let us = target(url);
        let mailbox = mailbox();
        assert!(mailbox.listening(&us, None).await.is_err());
        assert_eq!(
            mailbox.listening(&us, Some("\"t\"")).await.unwrap(),
            Listened::Unchanged
        );
    }

    /// agy's review of M5.4d: a 2xx that isn't the mailbox's answer (a proxy's page, a 204)
    /// counts as neither a delivery nor an ack; the mailbox's own answer does.
    #[tokio::test]
    async fn only_the_mailboxs_own_answer_counts() {
        let delivery = Delivery {
            messages: Vec::new(),
        };
        let ok = serde_json::to_string(&Delivered {
            stored: 0,
            repeated: 0,
            dropped: 0,
            unaccepted: 0,
            pushed_out: 0,
        })
        .unwrap()
        .leak();
        let (url, tokens) = serve((200, ok), (200, r#"{"acked": 1}"#)).await;
        let mailbox = mailbox();
        let us = target(url);
        mailbox.deliver(&us, &delivery).await.unwrap();
        mailbox.ack(&us, &["1".to_owned()], &[]).await.unwrap();
        assert_eq!(
            *tokens.lock().unwrap(),
            ["a-postman-token-long-enough", "a-postman-token-long-enough"]
        );
        for answer in [(200, "<html>sign in</html>"), (204, ""), (202, ok)] {
            let (url, _) = serve(answer, answer).await;
            let us = target(url);
            let delivered = mailbox.deliver(&us, &delivery).await;
            assert!(delivered.is_err(), "{answer:?}: {delivered:?}");
            let acked = mailbox.ack(&us, &["1".to_owned()], &[]).await;
            assert!(acked.is_err(), "{answer:?}: {acked:?}");
        }
    }

    /// agy's review of M5.4f: a report goes with the postman's introduction and token, and
    /// only the mailbox's `204` takes it, never a proxy's page.
    #[tokio::test]
    async fn a_report_goes_with_the_introduction_and_only_a_204_takes_it() {
        type Seen = Arc<std::sync::Mutex<Vec<(String, Option<String>, String)>>>;
        async fn report_box(status: u16) -> (String, Seen) {
            let seen: Seen = Arc::default();
            let kept = seen.clone();
            let app = axum::Router::new().route(
                REPORT_PATH,
                post(
                    move |uri: axum::http::Uri, headers: axum::http::HeaderMap, body: String| {
                        let kept = kept.clone();
                        async move {
                            let token = headers
                                .get(POSTMAN_TOKEN_HEADER)
                                .map(|t| t.to_str().unwrap().to_owned());
                            kept.lock().unwrap().push((
                                uri.query().unwrap_or_default().to_owned(),
                                token,
                                body,
                            ));
                            (
                                axum::http::StatusCode::from_u16(status).unwrap(),
                                "<html>sign in</html>",
                            )
                        }
                    },
                ),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            (url, seen)
        }
        let report = PostmanReport {
            to: "us".to_owned(),
            ..PostmanReport::default()
        };
        let mailbox = mailbox();
        let (url, seen) = report_box(204).await;
        mailbox.report(&target(url), &report).await.unwrap();
        let (query, token, body) = seen.lock().unwrap()[0].clone();
        assert_eq!(
            query,
            "postman=p1&copy=00000000-0000-4000-8000-00000000000a&federation=acme&version=test"
        );
        assert_eq!(token.as_deref(), Some("a-postman-token-long-enough"));
        assert_eq!(
            serde_json::from_str::<PostmanReport>(&body).unwrap(),
            report
        );
        for status in [200, 404, 500] {
            let (url, _) = report_box(status).await;
            let sent = mailbox.report(&target(url), &report).await;
            assert!(sent.is_err(), "{status}: {sent:?}");
        }
    }

    /// Decision 549: a delivery of Parcels counts only with the mailbox's own answer, one per
    /// item in order; a short or long list is no answer (a proxy's, or a truncated one).
    #[tokio::test]
    async fn a_parcels_answer_counts_only_with_one_answer_per_item() {
        let item = schedr_api::parcels::InItem {
            kind: "probe".to_owned(),
            id: "00000000-0000-4000-8000-000000000001".to_owned(),
            federation: "acme".to_owned(),
            sender: "us".to_owned(),
            own: false,
            depot: None,
            key: None,
            in_reply_to: None,
            data: None,
            deadline: jiff::Timestamp::UNIX_EPOCH,
        };
        let delivery = InDelivery { items: vec![item] };
        let one = r#"{"answers": [{"id": "x", "said": "delivered"}]}"#;
        let (url, _) = serve((200, one), (200, "{}")).await;
        let answers = mailbox().parcels_in(&target(url), &delivery).await.unwrap();
        assert_eq!(answers.answers.len(), 1);
        for wrong in [r#"{"answers": []}"#, "<html>sign in</html>"] {
            let (url, _) = serve((200, wrong), (200, "{}")).await;
            assert!(
                mailbox().parcels_in(&target(url), &delivery).await.is_err(),
                "{wrong}"
            );
        }
    }
}
