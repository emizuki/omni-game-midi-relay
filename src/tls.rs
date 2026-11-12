use rustls::pki_types::{
    CertificateDer, PrivateKeyDer,
    pem::{self, PemObject},
};
use std::{path::Path, sync::Arc};
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("cannot read TLS files: {0}")]
    Io(#[from] std::io::Error),
    #[error("empty or invalid certificate/key")]
    Invalid,
    #[error("invalid TLS certificate or key")]
    Config(#[from] rustls::Error),
}
fn read_error(error: pem::Error) -> TlsError {
    match error {
        pem::Error::Io(error) => TlsError::Io(error),
        _ => TlsError::Invalid,
    }
}
pub fn load_tls(cert_path: &Path, key_path: &Path) -> Result<Arc<rustls::ServerConfig>, TlsError> {
    let chain = CertificateDer::pem_file_iter(cert_path)
        .map_err(read_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(read_error)?;
    if chain.is_empty() {
        return Err(TlsError::Invalid);
    }
    // with_single_cert parses the leaf below. Check all non-leaf DER without
    // building a trust store or copying certificates; client trust stays separate.
    for cert in chain.iter().skip(1) {
        rustls::server::ParsedCertificate::try_from(cert)?;
    }
    let key = PrivateKeyDer::from_pem_file(key_path).map_err(read_error)?;
    Ok(Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(chain, key)?,
    ))
}
