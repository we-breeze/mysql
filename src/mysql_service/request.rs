//! Request handles share the service's pools and carry the context into transactions.

use super::*;
use crate::Mysql;

/// A request-bound view of an existing MySQL service.
pub struct RequestMysql<'a> {
    service: Cow<'a, MysqlService>,
    context: &'a Context,
}

impl MysqlService {
    /// Bind the request context while sharing this service's pools.
    pub fn with_ctx<'a>(&'a self, context: &'a Context) -> RequestMysql<'a> {
        #[cfg(brz_replay_enabled)]
        let service = {
            let mut service = self.clone();
            service.bound_context = Some(context.clone());
            Cow::Owned(service)
        };
        #[cfg(not(brz_replay_enabled))]
        let service = Cow::Borrowed(self);
        RequestMysql { service, context }
    }
}

impl<'a> brz_ctx::ContextBinding<'a, MysqlService> for RequestMysql<'a> {
    fn bind(service: &'a MysqlService, context: &'a Context) -> Self {
        service.with_ctx(context)
    }
}

impl RequestMysql<'_> {
    /// The context associated with this request.
    pub fn context(&self) -> &Context {
        self.context
    }
}

trait MysqlHandle: Send + Sync {
    fn service(&self) -> &MysqlService;
    fn with_key<K: MysqlRouteKey>(&self, key: K) -> Self;
    fn bound_context(&self) -> Option<&Context>;
}

impl MysqlHandle for MysqlService {
    fn service(&self) -> &MysqlService {
        self
    }
    fn with_key<K: MysqlRouteKey>(&self, key: K) -> Self {
        self.route(key)
    }
    fn bound_context(&self) -> Option<&Context> {
        self.bound_context.as_ref()
    }
}

impl MysqlHandle for RequestMysql<'_> {
    fn service(&self) -> &MysqlService {
        &self.service
    }
    fn with_key<K: MysqlRouteKey>(&self, key: K) -> Self {
        Self {
            service: Cow::Owned(self.service.route(key)),
            context: self.context,
        }
    }
    fn bound_context(&self) -> Option<&Context> {
        Some(self.context)
    }
}

impl<Handle: MysqlHandle> Mysql for Handle {
    type Transaction = MysqlTransactionService;

    fn with_route<R: MysqlRouting + 'static>(&self, routing: R) -> MysqlService {
        {
            let mut service = self.service().with_route(routing);
            service.bound_context = self.bound_context().cloned();
            service
        }
    }

    fn route<K: MysqlRouteKey>(&self, key: K) -> Self {
        self.with_key(key)
    }
    fn execute<S, A>(
        &self,
        sql: S,
        arguments: A,
    ) -> impl Future<Output = MysqlResult<MysqlExecution>> + Send
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
    {
        MysqlService::execute(self.service(), sql, arguments)
    }
    fn fetch_optional<S, A, T>(
        &self,
        sql: S,
        arguments: A,
    ) -> impl Future<Output = MysqlResult<Option<T>>> + Send
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send,
    {
        MysqlService::fetch_optional(self.service(), sql, arguments)
    }
    fn fetch_one<S, A, T>(
        &self,
        sql: S,
        arguments: A,
    ) -> impl Future<Output = MysqlResult<T>> + Send
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send,
    {
        MysqlService::fetch_one(self.service(), sql, arguments)
    }

    fn fetch<'service, S, A, T>(
        &'service self,
        sql: S,
        arguments: A,
    ) -> impl Stream<Item = MysqlResult<T>> + Send + 'service
    where
        S: AsRef<str> + Send + 'service,
        A: MysqlArgs + Send + 'service,
        T: FromMysqlRow + Send + 'service,
    {
        MysqlService::fetch(self.service(), sql, arguments)
    }
    fn fetch_all<S, A, T>(
        &self,
        sql: S,
        arguments: A,
    ) -> impl Future<Output = MysqlResult<Vec<T>>> + Send
    where
        S: AsRef<str> + Send,
        A: MysqlArgs + Send,
        T: FromMysqlRow + Send,
    {
        MysqlService::fetch_all(self.service(), sql, arguments)
    }

    fn with_transaction<T, F>(&self, operation: F) -> impl Future<Output = MysqlResult<T>>
    where
        T: Send,
        F: for<'transaction> AsyncFnOnce(&'transaction mut Self::Transaction) -> MysqlResult<T>
            + Send,
    {
        self.with_transaction_options(crate::MysqlTransactionOptions::default(), operation)
    }

    fn with_transaction_options<T, F>(
        &self,
        options: crate::MysqlTransactionOptions,
        operation: F,
    ) -> impl Future<Output = MysqlResult<T>>
    where
        T: Send,
        F: for<'transaction> AsyncFnOnce(&'transaction mut Self::Transaction) -> MysqlResult<T>
            + Send,
    {
        self.service()
            .with_transaction_with_context(self.bound_context(), options, operation)
    }
}
