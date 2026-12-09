use flowspec_server::platform::{poller, pump};
use flowspec_server::{config::Config, container::Container, mcp_server};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let config = Config::load().map_err(|e| anyhow::anyhow!("{e}"))?;
    let container = Arc::new(Container::build(config)?);

    // File support needs three devkitd tools; refuse to start without them
    // (same treatment as any other config error) rather than failing the
    // first run that carries an attachment.
    if let Some(files) = &container.config.files {
        let available = container
            .devkitd
            .list_tools()
            .await
            .map_err(|e| anyhow::anyhow!("files: could not list devkitd tools: {e}"))?;
        let missing: Vec<&str> = [&files.receive_tool, &files.list_tool, &files.send_tool]
            .into_iter()
            .filter(|t| !available.contains(*t))
            .map(|t| t.as_str())
            .collect();
        if !missing.is_empty() {
            anyhow::bail!(
                "files: devkitd does not expose the configured tool(s): {}",
                missing.join(", ")
            );
        }
    }

    // Boot recovery: turn every persisted `Running` run into ordinary events
    // before we start accepting new requests, so re-attach happens up front.
    container.scheduler.recover().await;

    let shutdown = CancellationToken::new();
    let ctrl_c = shutdown.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        ctrl_c.cancel();
    });

    // The platform connector is entirely absent when `config.platform` is
    // unset -- a pure-OpenClaw deployment spawns nothing extra here.
    let mut connector_handles = Vec::new();
    if let (Some(client), Some(platform_config)) =
        (&container.platform_client, &container.config.platform)
    {
        // Report capabilities, retrying until the platform accepts (it may be
        // down at boot). A 404 means an older platform without the endpoint:
        // log and stop, files and step retry simply stay off on its side.
        let mut capabilities = container
            .config
            .files
            .as_ref()
            .map(|files| files.capabilities())
            .unwrap_or_else(|| serde_json::json!({}));
        capabilities["retry_step"] = serde_json::Value::Bool(true);
        let cap_client = client.clone();
        let interval = Duration::from_secs(platform_config.poll_interval_secs);
        let cap_shutdown = shutdown.child_token();
        connector_handles.push(tokio::spawn(async move {
            loop {
                match cap_client.put_runtime(&capabilities).await {
                    Ok(()) => break,
                    Err(flowspec_server::platform::client::PlatformError::Http {
                        status: 404,
                        ..
                    }) => {
                        tracing::warn!("platform has no /runtime endpoint; capabilities not reported");
                        break;
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "reporting runtime capabilities failed; retrying");
                    }
                }
                tokio::select! {
                    _ = cap_shutdown.cancelled() => break,
                    _ = tokio::time::sleep(interval) => {}
                }
            }
        }));

        let poller_shutdown = shutdown.child_token();
        connector_handles.push(tokio::spawn(poller::run(
            client.clone(),
            container.state_store.clone(),
            container.scheduler.clone(),
            poller::PollerConfig {
                poll_interval: Duration::from_secs(platform_config.poll_interval_secs),
            },
            poller_shutdown,
        )));

        let pump_shutdown = shutdown.child_token();
        connector_handles.push(tokio::spawn(pump::run(
            client.clone(),
            container.state_store.clone(),
            pump::PumpConfig {
                poll_interval: Duration::from_secs(platform_config.poll_interval_secs),
                event_batch_size: platform_config.event_batch_size,
            },
            pump_shutdown,
        )));
    }

    let listen_addr = container.config.listen_addr.clone();
    let result = mcp_server::serve(&listen_addr, container.clone(), shutdown).await;

    // Abort in-flight step/hook wait tasks; their devkitd jobs keep running
    // and are re-attached by `recover()` on the next boot.
    container.scheduler.shutdown();

    // The connector loops observe the same shutdown token (via child
    // tokens) and exit on their own; just wait for them so `main` doesn't
    // return while they're mid-request.
    for handle in connector_handles {
        let _ = handle.await;
    }

    result?;
    Ok(())
}
