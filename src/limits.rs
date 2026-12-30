use super::*;

#[derive(Clone, Copy, FromPyObject)]
pub(super) struct RuntimeLimits {
    pub max_connections: usize,
    pub max_request_body_bytes: u64,
    pub max_request_header_fields: usize,
    pub max_request_header_bytes: usize,
    pub max_buffered_response_bytes: usize,
    pub max_response_header_fields: usize,
    pub max_response_header_bytes: usize,
    pub max_websocket_message_bytes: usize,
    pub header_read_timeout: f64,
    pub body_read_timeout: f64,
    pub handler_timeout: f64,
    pub response_write_timeout: f64,
}

impl Default for RuntimeLimits {
    fn default() -> Self {
        Self {
            max_connections: 64,
            max_request_body_bytes: MAX_BUFFER as u64,
            max_request_header_fields: MAX_HEADER_FIELDS,
            max_request_header_bytes: MAX_HEADER_BYTES,
            max_buffered_response_bytes: MAX_BUFFER,
            max_response_header_fields: MAX_HEADER_FIELDS,
            max_response_header_bytes: MAX_HEADER_BYTES,
            max_websocket_message_bytes: MAX_BUFFER,
            header_read_timeout: 10.0,
            body_read_timeout: 30.0,
            handler_timeout: 10.0,
            response_write_timeout: 10.0,
        }
    }
}

impl RuntimeLimits {
    pub(super) fn validate(&self) -> PyResult<()> {
        for (name, value, low, high) in [
            ("max_connections", self.max_connections, 1, 256),
            (
                "max_request_header_fields",
                self.max_request_header_fields,
                1,
                MAX_HEADER_FIELDS,
            ),
            (
                "max_request_header_bytes",
                self.max_request_header_bytes,
                1024,
                MAX_HEADER_BYTES,
            ),
            (
                "max_buffered_response_bytes",
                self.max_buffered_response_bytes,
                1,
                MAX_BUFFER,
            ),
            (
                "max_response_header_fields",
                self.max_response_header_fields,
                1,
                MAX_HEADER_FIELDS,
            ),
            (
                "max_response_header_bytes",
                self.max_response_header_bytes,
                1,
                MAX_HEADER_BYTES,
            ),
            (
                "max_websocket_message_bytes",
                self.max_websocket_message_bytes,
                128,
                MAX_BUFFER,
            ),
        ] {
            if !(low..=high).contains(&value) {
                return Err(PyValueError::new_err(format!("invalid {name}")));
            }
        }
        if !(1..=MAX_BUFFER as u64).contains(&self.max_request_body_bytes) {
            return Err(PyValueError::new_err("invalid max_request_body_bytes"));
        }
        for (name, value) in [
            ("header_read_timeout", self.header_read_timeout),
            ("body_read_timeout", self.body_read_timeout),
            ("handler_timeout", self.handler_timeout),
            ("response_write_timeout", self.response_write_timeout),
        ] {
            if !(0.05..=60.0).contains(&value) {
                return Err(PyValueError::new_err(format!("invalid {name}")));
            }
        }
        Ok(())
    }
}
