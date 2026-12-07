use cordis_process::{serve_extern_service, AsyncWorkerConfig};
use modular_service_host::carrier_equiv_contract::{EquivContractService, EquivImpl};
use std::sync::Arc;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::io::Result<()> {
    let adapter = EquivContractService::adapter(Arc::new(EquivImpl));
    serve_extern_service(adapter, AsyncWorkerConfig::default()).await
}
