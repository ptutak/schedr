//! Calls about events, messages and Parcels.

use super::{
    Client, ClientError, Method, NamedEventList, NamedEventView, PostEventRequest, Transport, path,
    to_body,
};

impl<T: Transport> Client<T> {
    /// `POST /api/v1/events`: posts an event (decision 354), sent under the current command key
    /// when [`with_command_key`] set one (so [`Client::submit`] can send it again safely).
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    ///
    /// [`with_command_key`]: crate::with_command_key
    pub async fn post_event(
        &self,
        event: &PostEventRequest,
    ) -> Result<NamedEventView, ClientError> {
        self.call(
            Method::Post,
            "/api/v1/events".to_owned(),
            Some(to_body(event)?),
        )
        .await
    }

    /// `POST /api/v1/messages`: sends a message to other deployments (decision 543), under the
    /// current command key as [`Self::post_event`] is.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn send_message(
        &self,
        message: &schedr_api::views::SendMessageRequest,
    ) -> Result<schedr_api::views::SentMessageView, ClientError> {
        self.call(
            Method::Post,
            "/api/v1/messages".to_owned(),
            Some(to_body(message)?),
        )
        .await
    }

    /// `POST /api/v1/parcels`: queues a Parcel to send (decision 549); sent again with the same
    /// command key (see [`Self::submit`]), it is the Parcel queued the first time.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn send_parcel(
        &self,
        parcel: &schedr_api::parcels::SendParcelRequest,
    ) -> Result<schedr_api::parcels::SentParcelView, ClientError> {
        self.call(
            Method::Post,
            "/api/v1/parcels".to_owned(),
            Some(to_body(parcel)?),
        )
        .await
    }

    /// `GET /api/v1/parcels/{id}`: a Parcel this deployment sent, its state and receipts.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails (none sent with that ID: not found) or the answer
    /// doesn't read.
    pub async fn parcel(
        &self,
        id: &str,
    ) -> Result<schedr_api::parcels::SentParcelView, ClientError> {
        self.call(Method::Get, format!("/api/v1/parcels/{}", path(id)), None)
            .await
    }

    /// `GET /api/v1/depots`: this deployment's depots, their readers and copies.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn depots(&self) -> Result<Vec<schedr_api::parcels::DepotView>, ClientError> {
        self.call(Method::Get, "/api/v1/depots".to_owned(), None)
            .await
    }

    /// `GET /api/v1/events`: the newest events posted, of `name` if given, at most `limit`.
    ///
    /// # Errors
    ///
    /// [`ClientError`] if the request fails or the answer doesn't read.
    pub async fn named_events(
        &self,
        name: Option<&str>,
        limit: u32,
    ) -> Result<NamedEventList, ClientError> {
        let name = name.map_or_else(String::new, |name| format!("&name={}", path(name)));
        self.call(
            Method::Get,
            format!("/api/v1/events?limit={limit}{name}"),
            None,
        )
        .await
    }
}
