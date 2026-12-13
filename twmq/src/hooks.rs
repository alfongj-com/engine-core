use std::borrow::Cow;

use crate::{DurableExecution, enqueue::Prepared, error::TwmqError, job::PushableJob};

// A minimal transaction context that hooks can use
pub struct TransactionContext<'a> {
    // Redis pipeline for arbitrary commands
    pipeline: &'a mut redis::Pipeline,
    // Queue name for context
    queue_name: Cow<'a, str>,
}

impl<'a> TransactionContext<'a> {
    pub fn new(pipeline: &'a mut redis::Pipeline, queue_name: String) -> Self {
        Self {
            pipeline,
            queue_name: Cow::Owned(queue_name),
        }
    }

    pub(crate) fn borrowed(pipeline: &'a mut redis::Pipeline, queue_name: &'a str) -> Self {
        Self {
            pipeline,
            queue_name: Cow::Borrowed(queue_name),
        }
    }

    // Return pipeline for arbitrary commands
    pub fn pipeline(&mut self) -> &mut redis::Pipeline {
        self.pipeline
    }

    // Queue name accessor
    pub fn queue_name(&self) -> &str {
        &self.queue_name
    }

    /// Schedule a job under the destination queue's usual deduplication rule.
    /// The destination check runs when the source pipeline commits.
    pub fn queue_job<H: DurableExecution>(
        &mut self,
        job: PushableJob<H>,
    ) -> Result<&mut Self, TwmqError> {
        let keys = job.queue.keys();
        let meta = job.queue.job_meta_hash_name(&job.options.id);
        Prepared::new(job.options)?.append(keys.push_keys(&meta), self.pipeline);
        Ok(self)
    }
}
