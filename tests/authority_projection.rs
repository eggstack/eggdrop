#[path = "../src/authority.rs"]
mod authority;

use authority::HeaderProjection;
use eggserve_primitives::{Authority, HeaderBlock, HttpVersion, Method, RequestHead, RequestTarget};

fn head(version: HttpVersion, authority: Option<&str>, fields: &[(&str, &[u8])]) -> RequestHead {
    let mut headers = HeaderBlock::new();
    for (name, value) in fields {
        headers.push_bytes(*name, value.to_vec()).unwrap();
    }
    RequestHead::new_with_authority(
        Method::get(),
        RequestTarget::parse("/").unwrap(),
        version,
        headers,
        authority.map(|value| Authority::parse(value).unwrap()),
    )
}

#[test]
fn modern_authority_first_and_ordinary_octets_preserved() {
    for version in [HttpVersion::Http2, HttpVersion::Http3] {
        for authority in ["example.test", "example.test:443", "[2001:db8::1]:8443"] {
            for existing in [false, true] {
                let mut fields: Vec<(&str, &[u8])> = vec![
                    ("x-opaque", b"\xff"),
                    ("cookie", b"a=1"),
                    ("x-forwarded-host", b"untrusted.test"),
                    ("cookie", b"b=2"),
                ];
                if existing {
                    fields.insert(2, ("Host", authority.as_bytes()));
                }
                let request = head(version, Some(authority), &fields);
                let projected = HeaderProjection::new(&request, 5, 512).unwrap();
                let actual: Vec<_> = projected.iter(&request).collect();
                assert_eq!(
                    actual,
                    vec![
                        ("host", authority.as_bytes()),
                        ("x-opaque", b"\xff".as_slice()),
                        ("cookie", b"a=1".as_slice()),
                        ("x-forwarded-host", b"untrusted.test".as_slice()),
                        ("cookie", b"b=2".as_slice()),
                    ]
                );
            }
        }
    }
}

#[test]
fn modern_rejects_ambiguous_or_missing_authority() {
    for version in [HttpVersion::Http2, HttpVersion::Http3] {
        for fields in [
            vec![("host", b"other.test".as_slice())],
            vec![
                ("host", b"example.test".as_slice()),
                ("Host", b"example.test".as_slice()),
            ],
            vec![("host", b"example.test:443".as_slice())],
            vec![("host", b"\xff".as_slice())],
        ] {
            let request = head(version, Some("example.test"), &fields);
            assert_eq!(
                HeaderProjection::new(&request, 100, 1024).unwrap_err().0,
                400
            );
        }
        let request = head(version, None, &[("host", b"example.test")]);
        assert_eq!(
            HeaderProjection::new(&request, 100, 1024).unwrap_err().0,
            400
        );
        let request = head(version, Some("example.test"), &[("host", b"EXAMPLE.TEST")]);
        let projection = HeaderProjection::new(&request, 1, 16).unwrap();
        assert_eq!(
            projection.iter(&request).collect::<Vec<_>>(),
            vec![("host", b"example.test".as_slice())]
        );
    }
}

#[test]
fn projected_field_and_octet_limits_are_inclusive() {
    for version in [HttpVersion::Http2, HttpVersion::Http3] {
        let request = head(version, Some("a.test"), &[("x", b"y")]);
        assert!(HeaderProjection::new(&request, 2, 12).is_ok());
        assert_eq!(
            HeaderProjection::new(&request, 1, 12).unwrap_err().0,
            431
        );
        assert_eq!(
            HeaderProjection::new(&request, 2, 11).unwrap_err().0,
            431
        );
        let request = head(
            version,
            Some("a.test"),
            &[("host", b"a.test"), ("x", b"y")],
        );
        assert!(HeaderProjection::new(&request, 2, 12).is_ok());
    }
}

#[test]
fn existing_http1_projection_unchanged() {
    for version in [HttpVersion::Http10, HttpVersion::Http11] {
        let request = head(
            version,
            Some("canonical.test"),
            &[("Host", b"original.test"), ("X", b"\xff"), ("X", b"second")],
        );
        let projection = HeaderProjection::new(&request, 1, 1).unwrap();
        assert_eq!(
            projection.iter(&request).collect::<Vec<_>>(),
            vec![
                ("Host", b"original.test".as_slice()),
                ("X", b"\xff".as_slice()),
                ("X", b"second".as_slice()),
            ]
        );
        let no_host = head(version, None, &[]);
        assert_eq!(
            HeaderProjection::new(&no_host, 1, 1)
                .unwrap()
                .iter(&no_host)
                .count(),
            0
        );
    }
}
