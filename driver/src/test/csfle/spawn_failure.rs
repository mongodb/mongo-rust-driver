use crate::{
    bson::doc,
    error::ErrorKind,
    test::get_client_options,
    Client,
};

use super::{Result, KV_NAMESPACE, LOCAL_KMS};

#[tokio::test]
async fn mongocryptd_spawn_failure_is_reported() -> Result<()> {
    let spawn_path = "/nonexistent/path/to/mongocryptd";
    let extra_options = doc! { "mongocryptdSpawnPath": spawn_path };
    
    let err = Client::encrypted_builder(
        get_client_options().await.clone(),
        KV_NAMESPACE.clone(),
        vec![LOCAL_KMS.clone()],
    )?
    .extra_options(extra_options)
    .disable_crypt_shared(true)
    .build()
    .await
    .unwrap_err();

    let msg = err.to_string();
    assert!(
        matches!(err.kind.as_ref(), ErrorKind::Io(e) if e.kind() == std::io::ErrorKind::NotFound),
        "unexpected error kind: {err}"
    );
    assert!(
        msg.contains("failed to spawn mongocryptd at") && msg.contains(spawn_path),
        "error does not describe the failed spawn: {msg}"
    );

    Ok(())
}
