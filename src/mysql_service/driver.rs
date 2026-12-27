//! Keep SQLx's pool, connection and protocol machinery out of callers' generic
//! parameter encoding and row decoding. Both executors already return the same
//! boxed futures and streams, so selecting one needs no additional allocation.

use futures_core::{future::BoxFuture, stream::BoxStream};
use futures_util::StreamExt;
use sqlx::{
    Arguments as _, Executor as _, MySql, MySqlConnection, MySqlPool,
    mysql::{MySqlArguments, MySqlRow},
};
use tokio::time::{Instant, error::Elapsed, timeout_at};

use super::map_sqlx_error;
use crate::{MysqlExecution, MysqlResult, routing::can_fetch_as_text};

pub(crate) enum Driver<'a> {
    Pool(&'a MySqlPool),
    Transaction(&'a mut MySqlConnection),
}

impl<'a> Driver<'a> {
    pub(crate) async fn execute(
        self,
        sql: &str,
        arguments: MySqlArguments,
    ) -> MysqlResult<MysqlExecution> {
        // Absent arguments select COM_QUERY, including for commands such as
        // SAVEPOINT that MySQL cannot prepare. Bound values use COM_STMT_EXECUTE.
        let result = if arguments.len() == 0 {
            match self {
                Self::Pool(pool) => pool.execute(sql),
                Self::Transaction(connection) => connection.execute(sql),
            }
        } else {
            let query = sqlx::query_with::<MySql, _>(sql, arguments);
            match self {
                Self::Pool(pool) => pool.execute(query),
                Self::Transaction(connection) => connection.execute(query),
            }
        }
        .await
        .map_err(map_sqlx_error)?;
        Ok(MysqlExecution {
            rows_affected: result.rows_affected(),
            last_insert_id: result.last_insert_id(),
        })
    }

    pub(crate) fn fetch_optional(
        self,
        sql: &'a str,
        arguments: MySqlArguments,
    ) -> BoxFuture<'a, sqlx::Result<Option<MySqlRow>>> {
        let query = fetch_query(sql, arguments);
        match self {
            Self::Pool(pool) => pool.fetch_optional(query),
            Self::Transaction(connection) => connection.fetch_optional(query),
        }
    }

    pub(crate) fn fetch(
        self,
        sql: &'a str,
        arguments: MySqlArguments,
        deadline: Instant,
    ) -> Rows<'a> {
        let query = fetch_query(sql, arguments);
        let stream = match self {
            Self::Pool(pool) => pool.fetch(query),
            Self::Transaction(connection) => connection.fetch(query),
        };
        Rows { stream, deadline }
    }
}

/// Only a single statement without placeholders can use the text read protocol.
fn fetch_query(sql: &str, arguments: MySqlArguments) -> (&str, Option<MySqlArguments>) {
    let use_text = arguments.len() == 0 && can_fetch_as_text(sql);
    (sql, (!use_text).then_some(arguments))
}

pub(crate) struct Rows<'a> {
    stream: BoxStream<'a, sqlx::Result<MySqlRow>>,
    deadline: Instant,
}

impl Rows<'_> {
    /// A row error can be yielded to the consumer, while expiry ends the stream.
    pub(crate) async fn next(&mut self) -> Result<Option<MysqlResult<MySqlRow>>, Elapsed> {
        let next = timeout_at(self.deadline, self.stream.next()).await?;
        Ok(next.map(|row| row.map_err(map_sqlx_error)))
    }
}
