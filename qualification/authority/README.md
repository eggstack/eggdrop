# Application authority projection

The shared HTTP application bridge normalizes canonical HTTP/2 and HTTP/3
request authority to one leading lowercase Host header, preserving ordinary
header order, duplicates and raw values. A supplied Host must match the
canonical authority case-insensitively; multiple Host fields, missing
canonical authority and conflicting values fail closed. No default-port
rewriting or equivalent IPv6 text normalization is performed. The projected
fields and octets remain within configured request-header limits. HTTP/1.x
header projection and trusted-proxy behavior remain unchanged.

The Rust canonical request fixtures exercise the same projection used by the
application bridge; installed-wheel HTTP/1 regression spans all four adapters.
These are not modern transport integration or deployment tests. RSGI's
separate optional authority field and HTTP/2/3 WebSocket semantics remain
outside this qualification.
