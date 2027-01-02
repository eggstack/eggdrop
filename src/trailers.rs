use super::*;
use eggserve_primitives::trailers::{TrailerDeclaration, Trailers};
use eggserve_primitives::{HeaderBlock, HttpVersion};

pub(super) fn capable(head: &RequestHead) -> bool {
    head.version() == HttpVersion::Http11
        && !head.method().is_head()
        && head.headers().get_first("te").is_some_and(|value| {
            value.to_str().is_ok_and(|text| {
                text.split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("trailers"))
            })
        })
}

pub(super) fn declaration(headers: &mut Vec<(Vec<u8>, Vec<u8>)>) -> PyResult<TrailerDeclaration> {
    let mut names = Vec::new();
    let mut retained = Vec::with_capacity(headers.len());
    for (name, value) in headers.drain(..) {
        if name.eq_ignore_ascii_case(b"trailer") {
            let text = std::str::from_utf8(&value)
                .map_err(|_| PyValueError::new_err("invalid trailer declaration"))?;
            names.extend(text.split(',').map(str::trim).map(str::to_owned));
        } else {
            retained.push((name, value));
        }
    }
    *headers = retained;
    TrailerDeclaration::from_names(names)
        .map_err(|_| PyValueError::new_err("invalid trailer declaration"))
}

pub(super) struct TrailerProducer {
    declaration: TrailerDeclaration,
    sender: oneshot::Sender<Trailers>,
}

pub(super) struct TrailerReceiver {
    pub declaration: TrailerDeclaration,
    receiver: oneshot::Receiver<Trailers>,
    timeout: Duration,
}

impl TrailerProducer {
    pub fn pair(declaration: TrailerDeclaration, timeout: Duration) -> (Self, TrailerReceiver) {
        let (sender, receiver) = oneshot::channel();
        (
            Self {
                declaration: declaration.clone(),
                sender,
            },
            TrailerReceiver {
                declaration,
                receiver,
                timeout,
            },
        )
    }

    pub fn closed(&self) -> bool {
        self.sender.is_closed()
    }

    pub fn finish(self, headers: Vec<(Vec<u8>, Vec<u8>)>) -> PyResult<()> {
        use eggserve_primitives::trailers::{
            DEFAULT_MAX_TRAILER_BYTES, DEFAULT_MAX_TRAILER_FIELDS,
        };
        if headers.len() > DEFAULT_MAX_TRAILER_FIELDS
            || headers
                .iter()
                .map(|(name, value)| name.len().saturating_add(value.len()))
                .sum::<usize>()
                > DEFAULT_MAX_TRAILER_BYTES
        {
            return Err(PyValueError::new_err("response trailers exceed limit"));
        }
        let mut block = HeaderBlock::new();
        for (name, value) in headers {
            let name = String::from_utf8(name)
                .map_err(|_| PyValueError::new_err("invalid response trailer"))?;
            if name != name.to_ascii_lowercase() || !self.declaration.contains(&name) {
                return Err(PyValueError::new_err(
                    "undeclared or invalid response trailer",
                ));
            }
            block
                .push_bytes(name, value)
                .map_err(|_| PyValueError::new_err("invalid response trailer"))?;
        }
        let trailers =
            Trailers::new(block).map_err(|_| PyValueError::new_err("invalid response trailers"))?;
        self.sender
            .send(trailers)
            .map_err(|_| PyRuntimeError::new_err("response no longer active"))
    }
}

impl TrailerReceiver {
    pub async fn receive(
        self,
        mut guard: DisconnectGuard,
    ) -> Result<Option<Trailers>, ResponseStreamError> {
        let trailers = tokio::time::timeout(self.timeout, self.receiver)
            .await
            .map_err(|_| ResponseStreamError::new("response trailers timed out"))?
            .map_err(|_| ResponseStreamError::new("application dropped response trailers"))?;
        guard.armed = false;
        Ok((!trailers.is_empty()).then_some(trailers))
    }
}
