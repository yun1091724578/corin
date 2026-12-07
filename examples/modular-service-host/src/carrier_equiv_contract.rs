use cordis::core::{CallContext, StreamSink};
use cordis::ErrorPayload;
use serde_json::{json, Value};

#[cordis::service(name = "equiv", version = 1, envelope = "object")]
pub trait EquivContract {
    async fn echo(&self, msg: String) -> Result<String, ErrorPayload>;
    async fn slow_wait(&self, ctx: CallContext) -> Result<String, ErrorPayload>;
    #[stream]
    async fn count_stream(
        &self,
        count: u32,
        fail_after: bool,
        sink: StreamSink,
    ) -> Result<(), ErrorPayload>;
    #[stream]
    async fn panic_stream(&self, sink: StreamSink) -> Result<(), ErrorPayload>;
}

#[derive(Default)]
pub struct EquivImpl;

#[cordis::service_impl]
impl EquivContract for EquivImpl {
    async fn echo(&self, msg: String) -> Result<String, ErrorPayload> {
        if msg == "fail" {
            return Err(ErrorPayload::new("explicit business failure")
                .with_code("equiv.business_fail")
                .with_category("business")
                .with_certainty("not_executed")
                .with_retry("never")
                .with_detail(json!({ "reason": "bad_input" })));
        }
        Ok(format!("echo:{msg}"))
    }

    async fn slow_wait(&self, ctx: CallContext) -> Result<String, ErrorPayload> {
        tokio::select! {
            _ = ctx.cancel().cancelled() => Err(
                ErrorPayload::new("cancelled in flight")
                    .with_code("host_cancel")
                    .with_category("cancel")
                    .with_certainty("unknown")
                    .with_retry("unknown")
            ),
            _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => Ok("done".to_string()),
        }
    }

    async fn count_stream(
        &self,
        count: u32,
        fail_after: bool,
        sink: StreamSink,
    ) -> Result<(), ErrorPayload> {
        for idx in 1..=count {
            if sink.send(Value::from(idx)).await != cordis::core::PushOutcome::Sent {
                return Ok(());
            }
        }
        if fail_after {
            sink.fail_after_drain_payload(
                ErrorPayload::new("stream failed after drain")
                    .with_code("equiv.stream_fail")
                    .with_category("business")
                    .with_certainty("reported")
                    .with_retry("never")
                    .with_detail(json!({ "emitted": count })),
            );
            return Ok(());
        }
        sink.close();
        Ok(())
    }

    async fn panic_stream(&self, sink: StreamSink) -> Result<(), ErrorPayload> {
        let _ = sink.send(Value::from(1)).await;
        tokio::task::yield_now().await;
        panic!("boom inside stream provider");
    }
}
