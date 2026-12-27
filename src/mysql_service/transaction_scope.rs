//! Root transaction construction keeps setup and BEGIN on one checked-out connection.
use super::*;
use crate::MysqlTransactionOptions;
use crate::transaction::{inner::InnerTransaction, owned::ConfiguredTransaction};

impl MysqlService {
    /// Runs one transaction, committing on Ok and rolling back on Err.
    pub fn with_transaction<T, F>(&self, operation: F) -> impl Future<Output = MysqlResult<T>>
    where
        T: Send,
        F: for<'transaction> AsyncFnOnce(
                &'transaction mut MysqlTransactionService,
            ) -> MysqlResult<T>
            + Send,
    {
        self.with_transaction_options(MysqlTransactionOptions::default(), operation)
    }

    /// Apply typed characteristics before BEGIN. Successful transactions return
    /// the connection without changing its session defaults. Setup cancellation
    /// discards it; cancellation inside the callback queues ordinary rollback.
    /// Nested savepoints retain this transaction's isolation.
    pub fn with_transaction_options<T, F>(
        &self,
        options: MysqlTransactionOptions,
        operation: F,
    ) -> impl Future<Output = MysqlResult<T>>
    where
        T: Send,
        F: for<'transaction> AsyncFnOnce(
                &'transaction mut MysqlTransactionService,
            ) -> MysqlResult<T>
            + Send,
    {
        self.with_transaction_with_context(self.bound_context.as_ref(), options, operation)
    }

    pub(super) async fn with_transaction_with_context<T, F>(
        &self,
        context: Option<&Context>,
        options: MysqlTransactionOptions,
        operation: F,
    ) -> MysqlResult<T>
    where
        T: Send,
        F: for<'transaction> AsyncFnOnce(
                &'transaction mut MysqlTransactionService,
            ) -> MysqlResult<T>
            + Send,
    {
        let observation = Observation::transaction(self.metrics.transaction);
        let result = run_with_timeout(self.query_timeout, async move {
            let mut transaction = self.begin_transaction(context, options).await?;
            match operation(&mut transaction).await {
                Ok(value) => {
                    transaction.commit().await?;
                    Ok(value)
                }
                Err(operation) => match transaction.rollback().await {
                    Ok(()) => Err(operation),
                    Err(rollback) => Err(MysqlError::TransactionRollback {
                        operation: Box::new(operation),
                        rollback: Box::new(rollback),
                    }),
                },
            }
        })
        .await;
        observation.finish(result.is_ok());
        result
    }

    async fn begin_transaction(
        &self,
        context: Option<&Context>,
        options: MysqlTransactionOptions,
    ) -> MysqlResult<MysqlTransactionService> {
        let inner = match options.isolation_level {
            Some(level) => InnerTransaction::Configured(
                ConfiguredTransaction::begin(&self.master_pool, level).await?,
            ),
            None => {
                InnerTransaction::Ordinary(self.master_pool.begin().await.map_err(map_sqlx_error)?)
            }
        };
        Ok(MysqlTransactionService {
            inner: Some(inner),
            context: context.cloned().unwrap_or_default(),
            route: self.routing.clone(),
            query_timeout: self.query_timeout,
        })
    }
}
