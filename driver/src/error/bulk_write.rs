use std::collections::HashMap;

use crate::{
    error::{WriteConcernError, WriteError},
    results::{BulkWriteResult, SummaryBulkWriteResult, VerboseBulkWriteResult},
};

/// An error that occurred while executing [`bulk_write`](crate::Client::bulk_write).
///
/// If an additional error occurred that was not the result of an individual write failing or a
/// write concern error, it can be retrieved by calling [`source`](core::error::Error::source) on
/// the [`Error`](struct@crate::error::Error) in which this value is stored.
///
/// # Handling a failed bulk write
///
/// The keys of [`write_errors`](BulkWriteError::write_errors) and of the maps in a
/// [`VerboseBulkWriteResult`] are indexes into the list of models that was passed to
/// [`bulk_write`](crate::Client::bulk_write), so the outcome of each write can be looked up by its
/// position in that list:
///
/// - A write with an entry in `write_errors` was rejected by the server. Whether sending it again
///   can succeed depends on the error's `code` and on the application, so the driver does not
///   classify these errors.
/// - A write with an entry in a verbose [`partial_result`](BulkWriteError::partial_result)
///   succeeded.
/// - A write with neither succeeded if the bulk write was unordered and there is no additional
///   error (see above). In an ordered bulk write, the writes after the first write error were not
///   attempted. If there is an additional error, such as a network error, the driver did not send
///   the remaining writes and cannot tell whether the writes it was sending when the error occurred
///   reached the server.
///
/// A write concern error does not mean that a write failed: the writes were applied, but the server
/// could not confirm that they satisfy the requested write concern.
///
/// If the first command sent to the server fails as a whole, the error is returned as it is and
/// does not contain a `BulkWriteError`.
///
/// ```rust
/// # use std::error::Error as _;
/// # use mongodb::{error::{ErrorKind, Result}, options::WriteModel, Client};
/// # async fn run() -> Result<()> {
/// # let client: Client = todo!();
/// # let models: Vec<WriteModel> = todo!();
/// let Err(error) = client.bulk_write(models.clone()).ordered(false).await else {
///     return Ok(());
/// };
/// let ErrorKind::BulkWrite(bulk_write_error) = error.kind.as_ref() else {
///     return Err(error);
/// };
///
/// let stopped_early = error.source().is_some();
/// let mut rejected = Vec::new();
/// let mut unknown = Vec::new();
/// for (index, model) in models.into_iter().enumerate() {
///     match bulk_write_error.write_errors.get(&index) {
///         Some(write_error) => rejected.push((model, write_error)),
///         // Without verbose results, a write that has no error is only known to have
///         // succeeded if all of the writes were attempted.
///         None if stopped_early => unknown.push(model),
///         None => {}
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct BulkWriteError {
    /// The write concern errors that occurred.
    pub write_concern_errors: Vec<WriteConcernError>,

    /// The individual write errors that occurred.
    pub write_errors: HashMap<usize, WriteError>,

    /// The results of any successful writes. This value will only be populated if one or more
    /// writes succeeded.
    pub partial_result: Option<PartialBulkWriteResult>,
}

/// The results of a partially-successful [`bulk_write`](crate::Client::bulk_write) operation.
#[derive(Clone, Debug)]
#[cfg_attr(test, derive(serde::Serialize))]
#[cfg_attr(test, serde(untagged))]
pub enum PartialBulkWriteResult {
    /// Summary bulk write results. This variant will be populated if
    /// [`verbose_results`](crate::action::BulkWrite::verbose_results) was not configured in the
    /// call to [`bulk_write`](crate::Client::bulk_write).
    Summary(SummaryBulkWriteResult),

    /// Verbose bulk write results. This variant will be populated if
    /// [`verbose_results`](crate::action::BulkWrite::verbose_results) was configured in the call
    /// to [`bulk_write`](crate::Client::bulk_write).
    Verbose(VerboseBulkWriteResult),
}

impl PartialBulkWriteResult {
    pub(crate) fn merge(&mut self, other: Self) {
        match (self, other) {
            (Self::Summary(this), Self::Summary(other)) => this.merge(other),
            (Self::Verbose(this), Self::Verbose(other)) => this.merge(other),
            // The operation execution path makes this an unreachable state
            _ => unreachable!(),
        }
    }
}

impl BulkWriteError {
    pub(crate) fn merge(&mut self, other: Self) {
        self.write_concern_errors.extend(other.write_concern_errors);
        self.write_errors.extend(other.write_errors);
        if let Some(other_partial_result) = other.partial_result {
            self.merge_partial_results(other_partial_result);
        }
    }

    pub(crate) fn merge_partial_results(&mut self, other_partial_result: PartialBulkWriteResult) {
        if let Some(ref mut partial_result) = self.partial_result {
            partial_result.merge(other_partial_result);
        } else {
            self.partial_result = Some(other_partial_result);
        }
    }
}
