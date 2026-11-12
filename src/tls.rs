use rustls::pki_types::{
    CertificateDer, PrivateKeyDer,
    pem::{self, PemObject},
};
use std::{path::Path, sync::Arc};
const CERT_FIELD: &str = "tls_cert_chain_path";
const KEY_FIELD: &str = "tls_private_key_path";
/// Messages name the configuration field and a fixed reason or OS error text. They never include
/// PEM text: the lines of a key file are secret.
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("{field}: cannot read file: {source}")]
    Read {
        field: &'static str,
        source: std::io::Error,
    },
    #[error("{field}: {reason}")]
    Pem {
        field: &'static str,
        reason: &'static str,
    },
    #[error("invalid TLS certificate or key: {0}")]
    Config(#[from] rustls::Error),
}
fn read_error(field: &'static str, error: pem::Error) -> TlsError {
    match error {
        pem::Error::Io(source) => TlsError::Read { field, source },
        pem::Error::NoItemsFound => TlsError::Pem {
            field,
            reason: "no PEM item found",
        },
        _ => TlsError::Pem {
            field,
            reason: "malformed PEM",
        },
    }
}
pub fn load_tls(cert_path: &Path, key_path: &Path) -> Result<Arc<rustls::ServerConfig>, TlsError> {
    let chain = CertificateDer::pem_file_iter(cert_path)
        .map_err(|error| read_error(CERT_FIELD, error))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| read_error(CERT_FIELD, error))?;
    if chain.is_empty() {
        return Err(TlsError::Pem {
            field: CERT_FIELD,
            reason: "no certificate found",
        });
    }
    // with_single_cert parses the leaf below. Check all non-leaf DER without
    // building a trust store or copying certificates; client trust stays separate.
    for cert in chain.iter().skip(1) {
        rustls::server::ParsedCertificate::try_from(cert)?;
    }
    let key =
        PrivateKeyDer::from_pem_file(key_path).map_err(|error| read_error(KEY_FIELD, error))?;
    Ok(Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(chain, key)?,
    ))
}
