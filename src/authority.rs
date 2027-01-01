use eggserve_primitives::{HttpVersion, RequestHead};

#[derive(Debug)]
pub(crate) enum HeaderProjection {
    Original,
    Modern(Vec<u8>),
}

impl HeaderProjection {
    pub(crate) fn new(
        head: &RequestHead,
        max_fields: usize,
        max_bytes: usize,
    ) -> Result<Self, (u16, &'static str)> {
        if !matches!(head.version(), HttpVersion::Http2 | HttpVersion::Http3) {
            return Ok(Self::Original);
        }
        let authority = head
            .authority()
            .ok_or((400, "missing request authority"))?
            .as_bytes();
        let mut seen_host = false;
        let mut fields = 1usize;
        let mut bytes = 4usize.saturating_add(authority.len());
        for entry in head.headers().iter() {
            let name = entry.name.as_str();
            let value = entry.value.as_bytes();
            if name.eq_ignore_ascii_case("host") {
                if seen_host || !authority.eq_ignore_ascii_case(value) {
                    return Err((400, "conflicting request authority"));
                }
                seen_host = true;
            } else {
                fields = fields.saturating_add(1);
                bytes = bytes.saturating_add(name.len()).saturating_add(value.len());
            }
        }
        if fields > max_fields || bytes > max_bytes {
            return Err((431, "request header limit"));
        }
        Ok(Self::Modern(authority.to_vec()))
    }

    pub(crate) fn iter<'a>(
        &'a self,
        head: &'a RequestHead,
    ) -> impl Iterator<Item = (&'a str, &'a [u8])> + 'a {
        let authority = match self {
            Self::Original => None,
            Self::Modern(value) => Some(("host", value.as_slice())),
        };
        authority.into_iter().chain(
            head.headers()
                .iter()
                .filter(move |entry| {
                    authority.is_none() || !entry.name.as_str().eq_ignore_ascii_case("host")
                })
                .map(|entry| (entry.name.as_str(), entry.value.as_bytes())),
        )
    }
}
