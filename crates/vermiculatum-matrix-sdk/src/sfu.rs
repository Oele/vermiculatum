//! The way into the SFUs that the media of a call goes through.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use matrix_sdk::sleep::sleep;
use matrix_sdk::timeout::timeout;
use tracing::{debug, warn};
use vermiculatum::livekit::{self, LivekitTransport, TokenRequest};
use vermiculatum::{ClientError, ErrorKind, MatrixClient, Member, Slot, Transport};

use crate::{Error, SdkClient, lock};

/// How long after a homeserver could not say how to get into our own SFU it
/// is asked again. Each time after that is twice as long.
const ASK_AGAIN_AFTER: Duration = Duration::from_millis(500);

/// How long we go on asking. An application may have the user wait for the
/// answer.
const ASK_AGAIN_FOR: Duration = Duration::from_secs(8);

/// What it takes to connect to the LiveKit room of a call on an SFU.
#[derive(Clone, Debug)]
pub struct SfuAccess {
    /// The WebSocket URL of the SFU.
    pub url: String,
    /// The token that lets us in. It does not last: get a new one for each
    /// connection.
    pub jwt: String,
}

/// The way into the SFUs of a call: [`Call::sfus`](crate::Call::sfus).
///
/// This borrows nothing from the call and does not keep it going. It does
/// not know when the call is over either: drop what is still being asked
/// then.
#[derive(Clone, Debug)]
pub struct Sfus {
    pub(crate) client: SdkClient,
    pub(crate) room_id: String,
    /// The spelling used by this call's membership and SFU token requests.
    pub(crate) wire_slot: Slot,
    /// The id our own membership goes by.
    pub(crate) member_id: String,
    pub(crate) transports: Vec<Transport>,
    /// The token services that the homeservers of members vouch for, by
    /// server name, as far as we looked.
    pub(crate) vouched: Arc<Mutex<HashMap<String, Vec<String>>>>,
}

impl Sfus {
    /// How to get into the SFU our own media goes to.
    ///
    /// There is no call without it. So a homeserver that cannot tell just
    /// then, as while it restarts, is asked again for some seconds before
    /// this fails.
    pub async fn own_sfu(&self) -> Result<SfuAccess, Error> {
        let transport = livekit::select(&self.transports).ok_or(Error::NoSfu)?;
        let mut refusal = match self.access(transport, self.client.user_id()).await {
            Ok(access) => return access.ok_or(Error::NoSfu),
            Err(error) => error,
        };
        let asking_again = async {
            let mut wait = ASK_AGAIN_AFTER;
            loop {
                match refusal.kind() {
                    ErrorKind::Transient => {}
                    ErrorKind::RateLimited { retry_after_ms } => {
                        wait = wait.max(Duration::from_millis(retry_after_ms.unwrap_or(0)));
                    }
                    _ => return None,
                }
                if wait >= ASK_AGAIN_FOR {
                    return None;
                }
                debug!(error = %refusal, ?wait, "no way into our own SFU yet");
                sleep(wait).await;
                match self.access(transport, self.client.user_id()).await {
                    Ok(access) => return Some(access),
                    Err(error) => refusal = error,
                }
                wait *= 2;
            }
        };
        match timeout(asking_again, ASK_AGAIN_FOR).await {
            Ok(Some(access)) => access.ok_or(Error::NoSfu),
            Ok(None) | Err(_) => Err(refusal),
        }
    }

    /// How to get into the SFU the media of a member comes from. `None` if
    /// the member does not publish on an SFU that we can get a token for.
    ///
    /// Members of one homeserver are usually on the same SFU, which takes
    /// one connection for all of them: compare the URLs.
    ///
    /// If our homeserver has no tokens for that SFU, this shows our OpenID
    /// token to the token service that the homeserver of the member vouches
    /// for: see [`livekit::may_show_openid_token`].
    ///
    /// This asks once: whether to ask again, and when, is for the
    /// application, as the call goes on without this member meanwhile. It
    /// is of use where the [kind](ClientError::kind) of the error is
    /// [`ErrorKind::Transient`] or [`ErrorKind::RateLimited`]. Wait longer
    /// each time, as some of those do not pass: a homeserver may have
    /// nothing at all at the address of its well-known, and in a browser
    /// one that it does not let web pages read looks the same. The wait
    /// that comes with [`ErrorKind::RateLimited`] may be the wish of a
    /// server that this member picked, which has five minutes at most: do
    /// not have the other members wait for it.
    pub async fn sfu_of(&self, member: &Member) -> Result<Option<SfuAccess>, Error> {
        match member.transport() {
            Some(transport) => self.access(transport, &member.user_id).await,
            None => Ok(None),
        }
    }

    async fn access(
        &self,
        transport: &Transport,
        publisher: &str,
    ) -> Result<Option<SfuAccess>, Error> {
        let request = TokenRequest::new(
            transport,
            publisher,
            &self.room_id,
            &self.wire_slot,
            self.client.user_id(),
            &self.member_id,
        );
        // The homeserver is the one to ask. Where it does not hand out
        // tokens, or the member does not say where its SFU is, there may
        // still be a token service from before homeservers did.
        let refusal = match request {
            Some(request) => match self.client.livekit_token(&request).await {
                Ok(jwt) => {
                    let url = request.url;
                    return Ok(Some(SfuAccess { url, jwt }));
                }
                Err(error) if error.kind() == ErrorKind::Unsupported => Some(error),
                Err(error) => return Err(error),
            },
            None => None,
        };
        let service_url = LivekitTransport::from_transport(transport)
            .and_then(|livekit| livekit.service_url.map(ToOwned::to_owned));
        match (service_url, refusal) {
            (Some(service_url), _) => {
                if !self.may_show_openid_token(&service_url, publisher).await? {
                    warn!(
                        ?publisher,
                        ?service_url,
                        "not showing our OpenID token to a token service nobody vouches for"
                    );
                    return Ok(None);
                }
                let (url, jwt) = self
                    .client
                    .legacy_livekit_token(&service_url, &self.room_id)
                    .await?;
                Ok(Some(SfuAccess { url, jwt }))
            }
            (None, Some(refusal)) => Err(refusal),
            (None, None) => Ok(None),
        }
    }

    /// Whether the standalone token service at `service_url`, where
    /// `publisher` publishes, may see our OpenID token: see
    /// [`livekit::may_show_openid_token`]. The homeserver of `publisher` is
    /// asked what it vouches for unless the service is one of ours.
    async fn may_show_openid_token(
        &self,
        service_url: &str,
        publisher: &str,
    ) -> Result<bool, Error> {
        if livekit::may_show_openid_token(service_url, &self.transports, &[]) {
            return Ok(true);
        }
        // Not even if it is vouched for.
        if !livekit::may_show_openid_token(service_url, &[], &[service_url]) {
            return Ok(false);
        }
        let Some((_, server)) = publisher.split_once(':') else {
            return Ok(false);
        };
        let known = lock(&self.vouched).get(server).cloned();
        let vouched = match known {
            Some(vouched) => vouched,
            None => match self.client.well_known_of(server).await {
                Ok(well_known) => {
                    let vouched: Vec<String> = livekit::vouched_service_urls(&well_known)
                        .into_iter()
                        .map(ToOwned::to_owned)
                        .collect();
                    lock(&self.vouched).insert(server.to_owned(), vouched.clone());
                    vouched
                }
                Err(error) => {
                    debug!(?server, %error, "could not read the well-known of a member's homeserver");
                    return vouches_for_nothing(error).map(|()| false);
                }
            },
        };
        let vouched: Vec<&str> = vouched.iter().map(String::as_str).collect();
        Ok(livekit::may_show_openid_token(service_url, &[], &vouched))
    }
}

/// Whether a homeserver whose well-known could not be read has none that
/// vouches for anything, rather than one that may be read later: then the
/// error is handed back.
fn vouches_for_nothing(error: Error) -> Result<(), Error> {
    match error.kind() {
        ErrorKind::Transient | ErrorKind::RateLimited { .. } => Err(error),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use matrix_sdk::reqwest::StatusCode;

    use super::*;

    #[test]
    fn a_well_known_that_is_not_there_is_not_one_to_ask_for_again() {
        let refused = |status| Error::Refused {
            status,
            errcode: String::new(),
            message: String::new(),
            retry_after_ms: None,
        };
        let not_json = serde_json::from_str::<serde_json::Value>("<html>").unwrap_err();
        assert!(vouches_for_nothing(refused(StatusCode::NOT_FOUND)).is_ok());
        assert!(vouches_for_nothing(refused(StatusCode::FORBIDDEN)).is_ok());
        assert!(vouches_for_nothing(not_json.into()).is_ok());
        assert!(vouches_for_nothing(refused(StatusCode::BAD_GATEWAY)).is_err());
        assert!(vouches_for_nothing(refused(StatusCode::TOO_MANY_REQUESTS)).is_err());
    }
}
