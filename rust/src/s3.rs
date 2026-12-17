//! Bound S3 instance credential discovery independently of object requests.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use hudi::object_store::aws::{
    AmazonS3, AmazonS3Builder, AmazonS3ConfigKey, AwsCredential, AwsCredentialProvider,
};
use hudi::object_store::{self, CredentialProvider};
use url::Url;

const IMDS_TIMEOUT: Duration = Duration::from_secs(2);
const DISABLE_IMDS: &str = "aws_ec2_metadata_disabled";

pub(crate) fn build_s3(
    url: &Url,
    options: impl IntoIterator<Item = (String, String)>,
) -> object_store::Result<AmazonS3> {
    let mut builder = AmazonS3Builder::new().with_url(url.to_string());
    let mut disable_imds = false;
    for (key, value) in options {
        let key = key.to_ascii_lowercase();
        if key == DISABLE_IMDS {
            disable_imds = value.eq_ignore_ascii_case("true");
        } else if let Ok(key) = key.parse() {
            builder = builder.with_config(key, value);
        }
    }
    if uses_instance_credentials(&builder) {
        // Reuse object_store's IMDS provider, including its IMDSv2 handling and credential cache.
        // Keep the data client's request retry policy separate from the credential deadline.
        let provider = if disable_imds {
            None
        } else {
            Some(builder.clone().build()?.credentials().clone())
        };
        builder = builder.with_credentials(Arc::new(BoundedImds { provider }));
    }
    builder.build()
}

/// Match the higher-priority providers in object_store 0.13's AmazonS3Builder.
/// A partial static key is left to the builder so it still reports the missing field.
fn uses_instance_credentials(builder: &AmazonS3Builder) -> bool {
    use AmazonS3ConfigKey::*;
    let has = |key| builder.get_config_value(&key).is_some();
    !has(AccessKeyId)
        && !has(SecretAccessKey)
        && !(has(WebIdentityTokenFile) && has(RoleArn))
        && !has(ContainerCredentialsRelativeUri)
        && !(has(ContainerCredentialsFullUri) && has(ContainerAuthorizationTokenFile))
}

#[derive(Debug)]
struct BoundedImds {
    provider: Option<AwsCredentialProvider>,
}

#[async_trait]
impl CredentialProvider for BoundedImds {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let provider = self.provider.as_ref().ok_or_else(|| {
            imds_error("EC2 instance metadata (IMDS) is disabled. Configure S3 credentials.")
        })?;
        tokio::time::timeout(IMDS_TIMEOUT, provider.get_credential())
            .await
            .map_err(|_| {
                imds_error("EC2 instance metadata (IMDS) timed out. Configure S3 credentials or set AWS_EC2_METADATA_DISABLED=true.")
            })?
    }
}

fn imds_error(message: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: std::io::Error::other(message).into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    fn s3_with(options: &[(&str, &str)]) -> AmazonS3 {
        build_s3(
            &Url::parse("s3://bucket/table").unwrap(),
            options
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string())),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn stalled_imds_lookup_is_bounded() {
        // A listening socket accepts the connection handshake but sends no response.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let store = s3_with(&[("aws_metadata_endpoint", &endpoint)]);
        let error = tokio::time::timeout(
            IMDS_TIMEOUT + Duration::from_secs(2),
            store.credentials().get_credential(),
        )
        .await
        .expect("credential lookup exceeded the test deadline")
        .err()
        .expect("the stalled endpoint should not yield credentials");
        assert!(error.to_string().contains("IMDS) timed out"), "{error}");
        listener.set_nonblocking(true).unwrap();
        assert!(
            listener.accept().is_ok(),
            "expected a request to the metadata endpoint"
        );
    }

    #[tokio::test]
    async fn imds_opt_out_preserves_static_credentials() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let store = s3_with(&[(DISABLE_IMDS, "TRUE"), ("aws_metadata_endpoint", &endpoint)]);
        let error = store.credentials().get_credential().await.err().unwrap();
        assert!(error.to_string().contains("IMDS) is disabled"), "{error}");

        let store = s3_with(&[
            (DISABLE_IMDS, "true"),
            ("aws_metadata_endpoint", &endpoint),
            ("aws_access_key_id", "static-key"),
            ("aws_secret_access_key", "static-secret"),
        ]);
        let credentials = store.credentials().get_credential().await.unwrap();
        assert_eq!(credentials.key_id, "static-key");
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn instance_profile_credentials_are_still_available() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            for (path, body) in [
                ("/latest/api/token", "test-token"),
                ("/latest/meta-data/iam/security-credentials/", "test-role"),
                (
                    "/latest/meta-data/iam/security-credentials/test-role",
                    r#"{"AccessKeyId":"instance-key","SecretAccessKey":"instance-secret","Token":"instance-token","Expiration":"2099-01-01T00:00:00Z"}"#,
                ),
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                stream.set_read_timeout(Some(IMDS_TIMEOUT)).unwrap();
                let mut request = BufReader::new(&stream);
                let mut line = String::new();
                request.read_line(&mut line).unwrap();
                assert_eq!(line.split_whitespace().nth(1), Some(path));
                loop {
                    line.clear();
                    request.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                }
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len(),
                )
                .unwrap();
            }
        });
        let store = s3_with(&[("aws_metadata_endpoint", &endpoint)]);
        let credentials = store.credentials().get_credential().await.unwrap();
        assert_eq!(credentials.key_id, "instance-key");
        assert_eq!(credentials.token.as_deref(), Some("instance-token"));
        server.join().unwrap();
    }
}
