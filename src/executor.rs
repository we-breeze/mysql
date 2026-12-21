//! Shared SQL execution on borrowed pool handles and transactions.
use crate::{FromMysqlRow, Mysql, MysqlArgs, MysqlExecution, MysqlResult, MysqlTransaction};
use futures_core::Stream;

/// Runs statements through the caller's handle, preserving routing and transaction scope.
/// Use `&M` for a pool or request handle and `&mut Tx` for an open transaction.
/// This interface does not open transactions or enforce read-only access.
///
/// ```
/// use brz_mysql::{MysqlExecutor, MysqlResult, MysqlRow, MysqlService, MysqlTransactionService};
///
/// async fn load(mut db: impl MysqlExecutor, id: i64) -> MysqlResult<MysqlRow> {
///     db.fetch_one("SELECT id FROM widgets WHERE id = ?", (id,)).await
/// }
///
/// async fn example(pool: &MysqlService, tx: &mut MysqlTransactionService) -> MysqlResult<()> {
///     load(pool, 1).await?;
///     load(&mut *tx, 2).await?;
///     load(tx, 3).await?;
///     Ok(())
/// }
/// ```
#[allow(async_fn_in_trait)]
pub trait MysqlExecutor: Send {
    async fn execute<S, A>(&mut self, sql: S, arguments: A) -> MysqlResult<MysqlExecution>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send;

    async fn fetch_optional<S, A, T>(&mut self, sql: S, arguments: A) -> MysqlResult<Option<T>>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send;

    async fn fetch_one<S, A, T>(&mut self, sql: S, arguments: A) -> MysqlResult<T>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send;

    fn fetch<'a, S, A, T>(
        &'a mut self,
        sql: S,
        arguments: A,
    ) -> impl Stream<Item = MysqlResult<T>> + Send + 'a
    where
        S: AsRef<str> + Send + 'a,
        A: MysqlArgs + Send + 'a,
        T: FromMysqlRow + Send + 'a;

    async fn fetch_all<S, A, T>(&mut self, sql: S, arguments: A) -> MysqlResult<Vec<T>>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send;
}

impl<M: Mysql> MysqlExecutor for &M {
    async fn execute<S, A>(&mut self, sql: S, arguments: A) -> MysqlResult<MysqlExecution>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
    {
        Mysql::execute(*self, sql, arguments).await
    }
    async fn fetch_optional<S, A, T>(&mut self, sql: S, arguments: A) -> MysqlResult<Option<T>>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send,
    {
        Mysql::fetch_optional(*self, sql, arguments).await
    }
    async fn fetch_one<S, A, T>(&mut self, sql: S, arguments: A) -> MysqlResult<T>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send,
    {
        Mysql::fetch_one(*self, sql, arguments).await
    }
    fn fetch<'a, S, A, T>(
        &'a mut self,
        sql: S,
        arguments: A,
    ) -> impl Stream<Item = MysqlResult<T>> + Send + 'a
    where
        S: AsRef<str> + Send + 'a,
        A: MysqlArgs + Send + 'a,
        T: FromMysqlRow + Send + 'a,
    {
        Mysql::fetch(*self, sql, arguments)
    }
    async fn fetch_all<S, A, T>(&mut self, sql: S, arguments: A) -> MysqlResult<Vec<T>>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send,
    {
        Mysql::fetch_all(*self, sql, arguments).await
    }
}

impl<Tx: MysqlTransaction> MysqlExecutor for &mut Tx {
    async fn execute<S, A>(&mut self, sql: S, arguments: A) -> MysqlResult<MysqlExecution>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
    {
        MysqlTransaction::execute(&mut **self, sql, arguments).await
    }
    async fn fetch_optional<S, A, T>(&mut self, sql: S, arguments: A) -> MysqlResult<Option<T>>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send,
    {
        MysqlTransaction::fetch_optional(&mut **self, sql, arguments).await
    }
    async fn fetch_one<S, A, T>(&mut self, sql: S, arguments: A) -> MysqlResult<T>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send,
    {
        MysqlTransaction::fetch_one(&mut **self, sql, arguments).await
    }
    fn fetch<'a, S, A, T>(
        &'a mut self,
        sql: S,
        arguments: A,
    ) -> impl Stream<Item = MysqlResult<T>> + Send + 'a
    where
        S: AsRef<str> + Send + 'a,
        A: MysqlArgs + Send + 'a,
        T: FromMysqlRow + Send + 'a,
    {
        MysqlTransaction::fetch(&mut **self, sql, arguments)
    }
    async fn fetch_all<S, A, T>(&mut self, sql: S, arguments: A) -> MysqlResult<Vec<T>>
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send,
    {
        MysqlTransaction::fetch_all(&mut **self, sql, arguments).await
    }
}
