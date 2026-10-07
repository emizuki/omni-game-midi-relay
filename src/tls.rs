use std::{fs::File, io::BufReader, path::Path, sync::Arc};
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("cannot read TLS files: {0}")]
    Io(#[from] std::io::Error),
    #[error("empty or invalid certificate/key")]
    Invalid,
    #[error("invalid TLS certificate or key")]
    Config(#[from] rustls::Error),
}
pub fn load_tls(cert_path: &Path, key_path: &Path) -> Result<Arc<rustls::ServerConfig>, TlsError> {
    let chain = rustls_pemfile::certs(&mut BufReader::new(File::open(cert_path)?))
        .collect::<Result<Vec<_>, _>>()?;
    if chain.is_empty() {
        return Err(TlsError::Invalid);
    }
    // with_single_cert parses the leaf below. Check all non-leaf DER without
    // building a trust store or copying certificates; client trust stays separate.
    for cert in chain.iter().skip(1) {
        rustls::server::ParsedCertificate::try_from(cert)?;
    }
    let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(key_path)?))?
        .ok_or(TlsError::Invalid)?;
    Ok(Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(chain, key)?,
    ))
}
