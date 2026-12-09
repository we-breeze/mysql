//! Application-facing MySQL contract.

use brz_ctx::Context;
use std::future::Future;
use std::time::Duration;

use futures_core::Stream;
use thiserror::Error;

use crate::{
    FromMysqlRow, MysqlArgs, MysqlRouteKey, MysqlRouting, MysqlService, MysqlTransactionOptions,
};

/// Result metadata for a write statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MysqlExecution {
    pub rows_affected: u64,
    pub last_insert_id: u64,
}

/// Current state of the service-owned connection pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolStats {
    pub size: u32,
    pub idle: usize,
    pub max_connections: u32,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MysqlError {
    #[error("invalid MySQL service configuration: {reason}")]
    InvalidConfig { reason: String },
    #[error("invalid MySQL connection URL")]
    InvalidUrl,
    #[error("invalid MySQL query: {reason}")]
    InvalidQuery { reason: String },
    #[error("cannot encode MySQL argument {position}: {message}")]
    EncodeArgument { position: usize, message: String },
    #[error("MySQL connection acquisition timed out")]
    PoolTimedOut,
    #[error("MySQL query timed out")]
    QueryTimedOut,
    #[error("MySQL row was not found")]
    RowNotFound,
    #[error("MySQL column {0:?} was not found")]
    ColumnNotFound(String),
    #[error("MySQL column index {index} is outside a row with {len} columns")]
    ColumnIndexOutOfBounds { index: usize, len: usize },
    #[error("MySQL result has {actual} columns; expected {expected}")]
    ColumnCount { expected: usize, actual: usize },
    #[error("MySQL column {column:?} unexpectedly contained NULL")]
    UnexpectedNull { column: String },
    #[error("cannot decode MySQL column {column:?} as {expected}")]
    Decode {
        column: String,
        expected: &'static str,
    },
    #[error("MySQL request failed (code {code:?}, SQLSTATE {sql_state:?}): {message}")]
    Database {
        code: Option<u16>,
        sql_state: Option<String>,
        message: String,
    },
    #[error("MySQL transaction failed: {operation}; rollback also failed: {rollback}")]
    TransactionRollback {
        operation: Box<MysqlError>,
        rollback: Box<MysqlError>,
    },
}

pub type MysqlResult<T> = Result<T, MysqlError>;

impl MysqlError {
    pub fn database_code(&self) -> Option<u16> {
        match self {
            Self::Database { code, .. } => *code,
            Self::TransactionRollback { operation, .. } => operation.database_code(),
            _ => None,
        }
    }

    pub fn database_sql_state(&self) -> Option<&str> {
        match self {
            Self::Database { sql_state, .. } => sql_state.as_deref(),
            Self::TransactionRollback { operation, .. } => operation.database_sql_state(),
            _ => None,
        }
    }

    pub fn is_duplicate_key(&self) -> bool {
        matches!(self.database_code(), Some(1022 | 1062 | 1169 | 1586 | 1859))
    }
}

/// Connection-pool and session configuration.
#[derive(Clone, Debug)]
pub struct MysqlServiceOptions {
    pub max_connections: u32,
    pub min_connections: u32,
    pub acquire_timeout: Duration,
    pub query_timeout: Duration,
    pub idle_timeout: Option<Duration>,
    pub max_lifetime: Option<Duration>,
    pub slow_acquire_threshold: Duration,
    /// Ping idle connections before acquisition. Disabled by default.
    pub test_before_acquire: bool,
    pub charset: String,
    pub timezone: Option<String>,
}

impl Default for MysqlServiceOptions {
    fn default() -> Self {
        Self {
            max_connections: 32,
            min_connections: 0,
            acquire_timeout: Duration::from_secs(2),
            query_timeout: Duration::from_secs(3),
            idle_timeout: Some(Duration::from_secs(10 * 60)),
            max_lifetime: Some(Duration::from_secs(60 * 60)),
            slow_acquire_threshold: Duration::from_secs(2),
            test_before_acquire: false,
            charset: "utf8mb4".to_string(),
            timezone: None,
        }
    }
}

impl MysqlServiceOptions {
    #[must_use]
    pub fn with_max_connections(mut self, value: u32) -> Self {
        self.max_connections = value;
        self
    }

    #[must_use]
    pub fn with_min_connections(mut self, value: u32) -> Self {
        self.min_connections = value;
        self
    }

    #[must_use]
    pub fn with_acquire_timeout(mut self, value: Duration) -> Self {
        self.acquire_timeout = value;
        self
    }

    #[must_use]
    pub fn with_query_timeout(mut self, value: Duration) -> Self {
        self.query_timeout = value;
        self
    }

    #[must_use]
    pub fn with_idle_timeout(mut self, value: Option<Duration>) -> Self {
        self.idle_timeout = value;
        self
    }

    #[must_use]
    pub fn with_max_lifetime(mut self, value: Option<Duration>) -> Self {
        self.max_lifetime = value;
        self
    }

    #[must_use]
    pub fn with_test_before_acquire(mut self, value: bool) -> Self {
        self.test_before_acquire = value;
        self
    }

    #[must_use]
    pub fn with_charset(mut self, value: impl Into<String>) -> Self {
        self.charset = value.into();
        self
    }

    #[must_use]
    pub fn with_timezone(mut self, value: impl Into<String>) -> Self {
        self.timezone = Some(value.into());
        self
    }
}

/// Data-access contract consumed by repositories and application services.
#[allow(async_fn_in_trait)]
pub trait Mysql: Send + Sync {
    type Transaction: MysqlTransaction;

    /// Bind an application routing policy to an owned handle sharing this
    /// service's connection pool. SQL arguments remain independent of routing.
    fn with_route<R>(&self, routing: R) -> MysqlService
    where
        R: MysqlRouting + 'static;

    /// Bind an explicit key on an independent handle sharing this service's
    /// policy and pool, preserving the implementation type. Without a policy
    /// this is a no-op, as on `MysqlService`.
    fn route<K: MysqlRouteKey>(&self, key: K) -> Self;

    /// Execute SQL directly using the text protocol when there are no bound
    /// parameters. SQL with bound parameters uses the prepared-statement protocol.
    fn execute<S, A>(
        &self,
        ctx: &Context,
        sql: S,
        arguments: A,
    ) -> impl Future<Output = MysqlResult<MysqlExecution>> + Send
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send;

    /// Fetch the first row, if any.
    ///
    /// A single statement with no bound parameters or placeholders is sent
    /// directly using the text protocol. SQL with bound parameters uses the
    /// prepared-statement protocol.
    fn fetch_optional<S, A, T>(
        &self,
        ctx: &Context,
        sql: S,
        arguments: A,
    ) -> impl Future<Output = MysqlResult<Option<T>>> + Send
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send;

    /// Fetch the first row or return [`MysqlError::RowNotFound`].
    ///
    /// A single statement with no bound parameters or placeholders is sent
    /// directly using the text protocol. SQL with bound parameters uses the
    /// prepared-statement protocol.
    fn fetch_one<S, A, T>(
        &self,
        ctx: &Context,
        sql: S,
        arguments: A,
    ) -> impl Future<Output = MysqlResult<T>> + Send
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send;

    /// Stream rows lazily.
    ///
    /// A single statement with no bound parameters or placeholders is sent
    /// directly using the text protocol. SQL with bound parameters uses the
    /// prepared-statement protocol.
    fn fetch<'service, S, A, T>(
        &'service self,
        ctx: &Context,
        sql: S,
        arguments: A,
    ) -> impl Stream<Item = MysqlResult<T>> + Send + 'service
    where
        S: AsRef<str> + Send + 'service,
        A: MysqlArgs + Send + 'service,
        T: FromMysqlRow + Send + 'service;

    /// Collect all rows into a vector.
    ///
    /// A single statement with no bound parameters or placeholders is sent
    /// directly using the text protocol. SQL with bound parameters uses the
    /// prepared-statement protocol.
    fn fetch_all<S, A, T>(
        &self,
        ctx: &Context,
        sql: S,
        arguments: A,
    ) -> impl Future<Output = MysqlResult<Vec<T>>> + Send
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send;

    /// Not declared `Send`: the returned future awaits the caller-supplied
    /// closure's future, which carries no `Send` bound of its own.
    async fn with_transaction<T, F>(&self, ctx: &Context, operation: F) -> MysqlResult<T>
    where
        T: Send,
        F: for<'transaction> AsyncFnOnce(&'transaction mut Self::Transaction) -> MysqlResult<T>
            + Send;

    /// Apply typed characteristics to this root transaction only. Implementations
    /// which do not provide options reject non-default values before the callback.
    async fn with_transaction_options<T, F>(
        &self,
        ctx: &Context,
        options: MysqlTransactionOptions,
        operation: F,
    ) -> MysqlResult<T>
    where
        T: Send,
        F: for<'transaction> AsyncFnOnce(&'transaction mut Self::Transaction) -> MysqlResult<T>
            + Send,
    {
        if options != MysqlTransactionOptions::default() {
            return Err(MysqlError::InvalidConfig {
                reason: "this MySQL implementation does not support transaction options".into(),
            });
        }
        self.with_transaction(ctx, operation).await
    }
}

/// Scoped query operations available inside Mysql::with_transaction.
#[allow(async_fn_in_trait)]
pub trait MysqlTransaction: Send {
    /// Execute SQL directly using the text protocol when there are no bound
    /// parameters. SQL with bound parameters uses the prepared-statement protocol.
    ///
    /// With `ai-strict`, accepts only INSERT, UPDATE, DELETE, REPLACE, or SELECT.
    /// Use [`MysqlNestedTransaction::with_transaction`] for nested SAVEPOINT scopes;
    /// return Ok/Err from the callback to complete the current scope.
    async fn execute<S, A>(
        &mut self,
        ctx: &Context,
        sql: S,
        arguments: A,
    ) -> MysqlResult<MysqlExecution>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send;

    /// Fetch the first row, if any.
    ///
    /// A single statement with no bound parameters or placeholders is sent
    /// directly using the text protocol. SQL with bound parameters uses the
    /// prepared-statement protocol.
    async fn fetch_optional<S, A, T>(
        &mut self,
        ctx: &Context,
        sql: S,
        arguments: A,
    ) -> MysqlResult<Option<T>>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send;

    /// Fetch the first row or return [`MysqlError::RowNotFound`].
    ///
    /// A single statement with no bound parameters or placeholders is sent
    /// directly using the text protocol. SQL with bound parameters uses the
    /// prepared-statement protocol.
    async fn fetch_one<S, A, T>(&mut self, ctx: &Context, sql: S, arguments: A) -> MysqlResult<T>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send;

    /// Stream rows lazily.
    ///
    /// A single statement with no bound parameters or placeholders is sent
    /// directly using the text protocol. SQL with bound parameters uses the
    /// prepared-statement protocol.
    fn fetch<'transaction, S, A, T>(
        &'transaction mut self,
        ctx: &Context,
        sql: S,
        arguments: A,
    ) -> impl Stream<Item = MysqlResult<T>> + Send + 'transaction
    where
        S: AsRef<str> + Send + 'transaction,
        A: MysqlArgs + Send + 'transaction,
        T: FromMysqlRow + Send + 'transaction;

    /// Collect all rows into a vector.
    ///
    /// A single statement with no bound parameters or placeholders is sent
    /// directly using the text protocol. SQL with bound parameters uses the
    /// prepared-statement protocol.
    async fn fetch_all<S, A, T>(
        &mut self,
        ctx: &Context,
        sql: S,
        arguments: A,
    ) -> MysqlResult<Vec<T>>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send;
}

/// Transaction handles which can borrow a nested savepoint on their connection.
/// The separate extension preserves existing custom `MysqlTransaction` handles.
#[allow(async_fn_in_trait)]
pub trait MysqlNestedTransaction: MysqlTransaction {
    /// A borrowed SAVEPOINT scope on the same connection and routing context.
    type Transaction<'transaction>: MysqlNestedTransaction
    where
        Self: 'transaction;

    /// Release a nested SAVEPOINT on Ok, or roll back to it on Err.
    /// The outer transaction remains open and owns the final commit.
    async fn with_transaction<'transaction, T, F>(
        &'transaction mut self,
        ctx: &Context,
        operation: F,
    ) -> MysqlResult<T>
    where
        Self: 'transaction,
        T: Send,
        F: for<'operation> AsyncFnOnce(
                &'operation mut Self::Transaction<'transaction>,
            ) -> MysqlResult<T>
            + Send;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MysqlRow;

    /// The point of declaring `Send` on the statement methods: a consumer can
    /// rely on it for a *generic* handle. Without the declaration these three
    /// functions do not compile, because an `async fn` in a trait carries no
    /// auto-trait information — a concrete implementation's futures being
    /// `Send` is not visible through the trait.
    fn execute_is_send<'a, M: Mysql>(
        mysql: &'a M,
        ctx: &'a Context,
    ) -> impl Future<Output = MysqlResult<MysqlExecution>> + Send + 'a {
        mysql.execute(ctx, "SELECT 1", ())
    }

    fn fetch_optional_is_send<'a, M: Mysql>(
        mysql: &'a M,
        ctx: &'a Context,
    ) -> impl Future<Output = MysqlResult<Option<MysqlRow>>> + Send + 'a {
        mysql.fetch_optional(ctx, "SELECT 1", ())
    }

    fn fetch_all_is_send<'a, M: Mysql>(
        mysql: &'a M,
        ctx: &'a Context,
    ) -> impl Future<Output = MysqlResult<Vec<MysqlRow>>> + Send + 'a {
        mysql.fetch_all(ctx, "SELECT 1", ())
    }

    #[test]
    fn statement_futures_are_send_for_any_handle() {
        // Compilation is the assertion; the bodies never run.
        let _ = (
            execute_is_send::<MysqlService>,
            fetch_optional_is_send::<MysqlService>,
            fetch_all_is_send::<MysqlService>,
        );
    }
}
