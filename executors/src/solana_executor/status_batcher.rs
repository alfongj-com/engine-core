//! Batch history polls and share overlapping finalized blockhash reads. Each
//! sender belongs to one endpoint and cluster. No result survives as a cache.
use super::StatusBatchWindow;
use super::rpc_cache::BoundedRpcSender;
use crate::metrics::{
    ExecutorFamily, ExecutorOperation, MetricChain, OperationOutcome, OperationTimer,
};
use crate::shared_read::SharedRead;
use futures::{StreamExt, stream::FuturesUnordered};
use serde_json::{Value, json};
use solana_rpc_client::rpc_sender::{RpcSender, RpcTransportStats};
use solana_rpc_client_api::{
    client_error::{Error as ClientError, ErrorKind, Result as ClientResult},
    request::{RpcError, RpcRequest, RpcResponseErrorData},
    response::{Response, RpcBlockhash},
};
use solana_transaction_status_client_types::TransactionStatus;
use std::sync::Arc;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    task::AbortHandle,
    time::Instant,
};

// Stay below the protocol's 256-signature maximum: one archival lookup can
// delay its entire HTTP request. This limits that cohort without longer timeouts.
const MAX_SIGNATURES: usize = 32;
const MAX_OUTSTANDING: usize = 256;
const MAX_IN_FLIGHT: usize = 4;

pub(super) struct CoalescingRpcSender {
    transport: Arc<BoundedRpcSender>,
    finalized_blockhash: SharedRead<'static, Result<Value, Arc<ClientError>>>,
    pending: mpsc::Sender<Poll>,
    capacity: Arc<Semaphore>,
    actor: AbortHandle,
    chain: MetricChain,
}

struct Poll {
    signature: String,
    reply: oneshot::Sender<ClientResult<Value>>,
    // Held across queueing, HTTP and fanout, including a cancelled HTTP consumer.
    _capacity: OwnedSemaphorePermit,
    wait: Option<OperationTimer>,
}

impl CoalescingRpcSender {
    pub(super) fn new(
        transport: BoundedRpcSender,
        chain: MetricChain,
        window: StatusBatchWindow,
    ) -> Self {
        let transport = Arc::new(transport);
        let (pending, receiver) = mpsc::channel(MAX_OUTSTANDING);
        let actor = tokio::spawn(coordinate(transport.clone(), receiver, window)).abort_handle();
        Self {
            transport,
            finalized_blockhash: SharedRead::default(),
            pending,
            capacity: Arc::new(Semaphore::new(MAX_OUTSTANDING)),
            actor,
            chain,
        }
    }

    async fn poll(&self, signature: String) -> ClientResult<Value> {
        let timer = OperationTimer::start(
            ExecutorFamily::Solana,
            self.chain,
            ExecutorOperation::StatusLogicalPoll,
        );
        let result = async {
            let capacity = self
                .capacity
                .clone()
                .try_acquire_owned()
                .map_err(|_| error("Solana status coordinator is full; retry later"))?;
            let (reply, result) = oneshot::channel();
            self.pending
                .try_send(Poll {
                    signature,
                    reply,
                    _capacity: capacity,
                    wait: Some(OperationTimer::start(
                        ExecutorFamily::Solana,
                        self.chain,
                        ExecutorOperation::StatusCoordinatorWait,
                    )),
                })
                .map_err(|_| error("Solana status coordinator is unavailable; retry later"))?;
            result
                .await
                .map_err(|_| error("Solana status coordinator stopped; retry later"))?
        }
        .await;
        timer.finish_result(&result);
        result
    }
}

impl Drop for CoalescingRpcSender {
    fn drop(&mut self) {
        // There is no strong-reference cycle. Shutdown drops queued and in-flight
        // reply senders, waking consumers instead of leaving a detached actor.
        self.actor.abort();
    }
}

fn error(message: &'static str) -> ClientError {
    ErrorKind::Custom(message.into()).into()
}

// Only the exact singleton/history policy used by recovery is eligible. Other
// methods, multi-signature calls and future/unknown options keep their own RPC.
fn eligible_signature(request: &RpcRequest, params: &Value) -> Option<String> {
    if !matches!(request, RpcRequest::GetSignatureStatuses) {
        return None;
    }
    let params = params.as_array()?;
    if params.len() != 2 {
        return None;
    }
    let signatures = params[0].as_array()?;
    let config = params[1].as_object()?;
    if signatures.len() != 1
        || config.len() != 1
        || config.get("searchTransactionHistory") != Some(&Value::Bool(true))
    {
        return None;
    }
    let signature = signatures[0].as_str()?;
    // Bound queued input even for direct callers of the sender trait. The SDK
    // supplies validated signatures; invalid direct requests pass through.
    signature.parse::<solana_signature::Signature>().ok()?;
    Some(signature.to_owned())
}

// Exactly the query used to build fresh instruction transactions. A different
// commitment, minimum context slot, or future SDK parameter must bypass this
// slot. No send, validation, status, or user-specific request can join it.
fn finalized_blockhash_query(request: &RpcRequest, params: &Value) -> bool {
    if !matches!(request, RpcRequest::GetLatestBlockhash) {
        return false;
    }
    let Some([Value::Object(config)]) = params.as_array().map(Vec::as_slice) else {
        return false;
    };
    config.len() == 1 && config.get("commitment").and_then(Value::as_str) == Some("finalized")
}

fn checked_blockhash(value: Value) -> ClientResult<Value> {
    // Do not multiply arbitrary RPC fields by the number of readers. Validate
    // the same typed response as the SDK and keep its hash and height paired.
    let invalid = || error("Invalid finalized blockhash response");
    if value["context"]["apiVersion"]
        .as_str()
        .is_some_and(|s| s.len() > 128)
        || value["value"]["blockhash"]
            .as_str()
            .is_none_or(|s| s.len() > 44)
    {
        return Err(invalid());
    }
    let response: Response<RpcBlockhash> = serde_json::from_value(value).map_err(|_| invalid())?;
    response
        .value
        .blockhash
        .parse::<solana_hash::Hash>()
        .map_err(|_| invalid())?;
    serde_json::to_value(response).map_err(|_| invalid())
}

#[async_trait::async_trait]
impl RpcSender for CoalescingRpcSender {
    async fn send(&self, request: RpcRequest, params: Value) -> ClientResult<Value> {
        if finalized_blockhash_query(&request, &params) {
            let transport = self.transport.clone();
            return self
                .finalized_blockhash
                .join(async move {
                    transport
                        .send(request, params)
                        .await
                        .and_then(checked_blockhash)
                        .map_err(Arc::new)
                })
                .await
                .map_err(|e| copy_batch_error(&e));
        }
        match eligible_signature(&request, &params) {
            Some(signature) => self.poll(signature).await,
            None => self.transport.send(request, params).await,
        }
    }

    fn get_transport_stats(&self) -> RpcTransportStats {
        self.transport.get_transport_stats()
    }

    fn url(&self) -> String {
        self.transport.url()
    }
}

async fn coordinate(
    transport: Arc<BoundedRpcSender>,
    mut receiver: mpsc::Receiver<Poll>,
    window: StatusBatchWindow,
) {
    let mut pending = Vec::with_capacity(MAX_SIGNATURES);
    let mut deadline = None;
    let mut in_flight = FuturesUnordered::new();
    loop {
        // Preserve the surviving callers' FIFO positions, including duplicates.
        // A cancelled entry is removed before request construction, never replaced
        // by a synthetic null that could change another caller's positional result.
        pending.retain(|poll: &Poll| !poll.reply.is_closed());
        if pending.is_empty() {
            deadline = None;
        }
        if in_flight.len() < MAX_IN_FLIGHT
            && !pending.is_empty()
            && (pending.len() == MAX_SIGNATURES || deadline.is_some_and(|at| Instant::now() >= at))
        {
            let batch = std::mem::replace(&mut pending, Vec::with_capacity(MAX_SIGNATURES));
            deadline = None;
            in_flight.push(dispatch(transport.clone(), batch));
            continue;
        }
        tokio::select! {
            poll = receiver.recv(), if pending.len() < MAX_SIGNATURES => {
                let Some(poll) = poll else { break; };
                if !poll.reply.is_closed() {
                    if pending.is_empty() { deadline = Some(Instant::now() + window.duration()); }
                    pending.push(poll);
                }
                while pending.len() < MAX_SIGNATURES {
                    match receiver.try_recv() {
                        Ok(poll) => {
                            if !poll.reply.is_closed() {
                                if pending.is_empty() {
                                    deadline = Some(Instant::now() + window.duration());
                                }
                                pending.push(poll);
                            }
                        }
                        Err(mpsc::error::TryRecvError::Empty) => break,
                        Err(mpsc::error::TryRecvError::Disconnected) => return,
                    }
                }
            }
            _ = in_flight.next(), if !in_flight.is_empty() => {}
            _ = async {
                if let Some(at) = deadline { tokio::time::sleep_until(at).await; }
            }, if deadline.is_some() && in_flight.len() < MAX_IN_FLIGHT => {}
        }
    }
    // Dropping the vectors/receiver resolves outstanding oneshots with an error;
    // dropping the bounded HTTP futures cancels those requests during shutdown.
}

fn copy_batch_error(source: &ClientError) -> ClientError {
    // Preserve only the numeric RPC code. Never copy provider text, URLs, wire
    // bytes or serde diagnostics into a fanout error or observability label.
    if let ErrorKind::RpcError(RpcError::RpcResponseError { code, .. }) = source.kind() {
        return RpcError::RpcResponseError {
            code: *code,
            message: "Solana RPC rejected the shared read".into(),
            data: RpcResponseErrorData::Empty,
        }
        .into();
    }
    error("Solana shared RPC read failed")
}

fn validate_response(value: Value, count: usize) -> ClientResult<Response<Vec<Value>>> {
    // Context is copied to each caller. Keep untrusted context metadata bounded
    // rather than multiplying a provider-controlled large string by batch size.
    if value
        .get("context")
        .and_then(|context| context.get("apiVersion"))
        .and_then(Value::as_str)
        .is_some_and(|version| version.len() > 128)
    {
        return Err(error("Solana status batch returned invalid context"));
    }
    let response: Response<Vec<Value>> = serde_json::from_value(value)
        .map_err(|_| error("Solana status batch returned malformed values or context"))?;
    if response.value.len() != count {
        return Err(error("Solana status batch returned an invalid value count"));
    }
    Ok(response)
}

fn validate_status(value: Value, context_slot: u64) -> ClientResult<Option<TransactionStatus>> {
    // A new/unknown transaction error or malformed status belongs to this one
    // position. Never poison healthy peers or substitute an invented null.
    let status: Option<TransactionStatus> = serde_json::from_value(value)
        .map_err(|_| error("Solana status entry is malformed; retry reconciliation"))?;
    if status.as_ref().is_some_and(|status| {
        status.slot > context_slot || status.err != status.status.clone().err()
    }) {
        return Err(error(
            "Solana status entry is inconsistent; retry reconciliation",
        ));
    }
    Ok(status)
}

async fn dispatch(transport: Arc<BoundedRpcSender>, mut batch: Vec<Poll>) {
    // Cancellation can race the actor's decision to flush. Check again at the
    // actual dispatch boundary; thereafter one cancelled consumer cannot abort peers.
    batch.retain(|poll| !poll.reply.is_closed());
    if batch.is_empty() {
        return;
    }
    for poll in &mut batch {
        if let Some(timer) = poll.wait.take() {
            timer.finish(OperationOutcome::Success);
        }
    }
    let signatures: Vec<&str> = batch.iter().map(|poll| poll.signature.as_str()).collect();
    let result = transport
        .send(
            RpcRequest::GetSignatureStatuses,
            json!([signatures, {"searchTransactionHistory":true}]),
        )
        .await
        .and_then(|value| validate_response(value, batch.len()));
    match result {
        Ok(response) => {
            for (poll, status) in batch.into_iter().zip(response.value) {
                if poll.reply.is_closed() {
                    continue;
                }
                let result = validate_status(status, response.context.slot)
                    .map(|status| json!({"context": response.context, "value": [status]}));
                let _ = poll.reply.send(result);
            }
        }
        Err(source) => {
            for poll in batch {
                let _ = poll.reply.send(Err(copy_batch_error(&source)));
            }
        }
    }
}

#[cfg(test)]
#[path = "status_batcher_tests.rs"]
mod tests;
