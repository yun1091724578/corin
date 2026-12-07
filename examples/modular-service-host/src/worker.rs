use cordis_process::{serve_service, AsyncWorkerConfig};
use modular_service_host::{ComputeContractService, ComputeImpl};
use std::sync::Arc;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::io::Result<()> {
    serve_service(
        ComputeContractService,
        Arc::new(ComputeImpl),
        AsyncWorkerConfig::default(),
    )
    .await
}
