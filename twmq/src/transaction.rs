//! Validate the entire queue transition in one Redis turn. Neither MULTI/EXEC
//! nor a Lua runtime error rolls back earlier commands. First validate types,
//! owner and operation arguments, then issue only the checked writes. No hook
//! data is interpolated into Lua and a lost reply never replays a command.
use crate::{
    COMPLETE_DRAIN,
    enqueue::PUSH,
    error::TwmqError,
    hooks::{FINISH_ADMISSION, RELEASE_OWNED_LOCK},
    metrics::{Outcome, Phase, QueueType, Timer},
    requeue::REQUEUE,
};
use redis::{Arg, Pipeline, Script, ScriptInvocation, aio::ConnectionManager};
use std::sync::LazyLock;

// The same fixed bodies run on their own for standalone admissions and
// retries. They accept a read-only pass when embedded below.
static COMMIT: LazyLock<Script> = LazyLock::new(|| {
    let mut lua = String::from("local scripts = {}\n");
    for (name, body) in SCRIPTS {
        lua.push_str(&format!(
            "scripts.{name} = function(KEYS, ARGV)\n{body}\nend\n"
        ));
    }
    lua.push_str(include_str!("transaction.lua"));
    Script::new(&lua)
});
const SCRIPTS: [(&str, &str); 5] = [
    ("push", PUSH),
    ("retry", REQUEUE),
    ("drain", COMPLETE_DRAIN),
    ("release", RELEASE_OWNED_LOCK),
    ("finish", FINISH_ADMISSION),
];

pub(crate) struct Lease<'a> {
    pub key: &'a str,
    pub active: &'a str,
    pub meta: &'a str,
    pub dedup: &'a str,
    pub id: &'a str,
    pub token: &'a str,
    pub lane: Option<&'a str>,
}

fn invalid() -> TwmqError {
    TwmqError::Runtime {
        message: "Unsupported or malformed queue hook command".into(),
    }
}

fn append(call: &mut ScriptInvocation<'_>, op: &redis::Cmd) -> Result<(), TwmqError> {
    let mut args = op.args_iter().map(|arg| match arg {
        Arg::Simple(value) => Ok(value),
        Arg::Cursor => Err(invalid()),
    });
    let name = args.next().ok_or_else(invalid)??;
    let (name, key_count) = if name == b"EVAL" {
        let body = args.next().ok_or_else(invalid)??;
        let (tag, _) = SCRIPTS
            .iter()
            .find(|(_, source)| body == source.as_bytes())
            .ok_or_else(invalid)?;
        let [digit @ b'1'..=b'8'] = args.next().ok_or_else(invalid)?? else {
            return Err(invalid());
        };
        (tag.as_bytes(), usize::from(*digit - b'0'))
    } else {
        if !matches!(
            name,
            b"HSET"
                | b"HDEL"
                | b"LPUSH"
                | b"RPUSH"
                | b"LTRIM"
                | b"SADD"
                | b"SREM"
                | b"DEL"
                | b"EXPIRE"
                | b"SET"
                | b"INCR"
                | b"INCRBY"
                | b"HINCRBY"
        ) {
            return Err(invalid());
        }
        (name, 1)
    };
    let count = args.len().checked_sub(key_count).ok_or_else(invalid)?;
    call.arg(name).arg(key_count).arg(count);
    for (index, arg) in args.enumerate() {
        if index < key_count {
            call.key(arg?);
        } else {
            call.arg(arg?);
        }
    }
    Ok(())
}

fn prepare(
    owner: Option<&Lease<'_>>,
    operations: &Pipeline,
) -> Result<ScriptInvocation<'static>, TwmqError> {
    let mut call = COMMIT.prepare_invoke();
    if let Some(l) = owner {
        call.key(l.key)
            .key(l.active)
            .key(l.meta)
            .key(l.dedup)
            .arg(1)
            .arg(l.id)
            .arg(l.token)
            .arg(l.lane.unwrap_or_default());
    } else {
        call.arg(0);
    }
    for command in operations.cmd_iter() {
        append(&mut call, command)?;
    }
    Ok(call)
}

/// Result of a conditional pending-set removal and its queued effects.
#[derive(Debug, PartialEq, Eq)]
pub enum PendingRemoval {
    Committed,
    OwnerChanged,
    Missing(String),
    Reserved(String),
}

/// Remove only these pending members and publish the prepared effects in one
/// Redis turn. The owner token must still match and no member may already have
/// an active reservation. Unrelated arrivals do not invalidate the operation.
pub async fn remove_pending(
    connection: &mut redis::aio::MultiplexedConnection,
    owner: (&str, &str),
    pending: &str,
    reserved: &str,
    members: &[&str],
    effects: &Pipeline,
) -> Result<PendingRemoval, TwmqError> {
    if members.is_empty() {
        return Err(invalid());
    }
    let mut call = COMMIT.prepare_invoke();
    call.key(owner.0)
        .key(pending)
        .key(reserved)
        .arg("pending")
        .arg(owner.1)
        .arg(members.len())
        .arg(members);
    for command in effects.cmd_iter() {
        append(&mut call, command)?;
    }
    let (status, id): (String, String) = call.invoke_async(connection).await?;
    match status.as_str() {
        "ok" => Ok(PendingRemoval::Committed),
        "owner" => Ok(PendingRemoval::OwnerChanged),
        "missing" => Ok(PendingRemoval::Missing(id)),
        "reserved" => Ok(PendingRemoval::Reserved(id)),
        _ => Err(invalid()),
    }
}

impl Lease<'_> {
    pub async fn commit(
        &self,
        redis: &ConnectionManager,
        operations: Pipeline,
    ) -> Result<bool, TwmqError> {
        let kind = if self.lane.is_some() {
            QueueType::Multilane
        } else {
            QueueType::Single
        };
        let timer = Timer::start(kind, Phase::Exec);
        let result = prepare(Some(self), &operations)?
            .invoke_async::<bool>(&mut redis.clone())
            .await;
        timer.finish(match result {
            Ok(true) => Outcome::Success,
            Ok(false) => Outcome::Conflict,
            Err(_) => Outcome::Error,
        });
        Ok(result?)
    }
}

// A cancellation already moved to failed and released its active ID.
// Its best-effort hook snapshot never gets authority over another lease.
pub(crate) async fn notify(
    redis: &ConnectionManager,
    operations: &Pipeline,
) -> Result<(), TwmqError> {
    if !operations.is_empty() {
        let _: bool = prepare(None, operations)?
            .invoke_async(&mut redis.clone())
            .await?;
    }
    Ok(())
}
