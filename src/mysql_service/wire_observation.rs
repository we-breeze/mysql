//! Annotate only wire SQL in a Replay build, after application SQL validation.

use std::borrow::Cow;

use brz_ctx::Context;

#[cfg(brz_replay_enabled)]
pub(crate) fn wire_sql<'sql>(sql: Cow<'sql, str>, context: Option<&Context>) -> Cow<'sql, str> {
    use brz_replay::context::Operation;
    let observation = context.and_then(Operation::new).or_else(Operation::current);
    match observation {
        Some(observation) => Cow::Owned(format!(
            "/*REPLAY.META {}*/ {sql}",
            observation.http_metadata()
        )),
        None => sql,
    }
}

#[cfg(not(brz_replay_enabled))]
pub(crate) fn wire_sql<'sql>(sql: Cow<'sql, str>, _: Option<&Context>) -> Cow<'sql, str> {
    sql
}

#[cfg(all(test, brz_replay_enabled))]
mod tests {
    use super::*;
    use brz_ctx::ContextId;

    #[test]
    fn each_wire_query_uses_the_bound_case_and_a_fresh_operation() {
        let case = ContextId::new_v4().to_string();
        let context = brz_replay::context::for_case(&Context::request(), case.as_bytes()).unwrap();
        let sql = "SELECT value FROM items WHERE id = ?";
        let first = wire_sql(Cow::Borrowed(sql), Some(&context));
        let second = wire_sql(Cow::Borrowed(sql), Some(&context));
        assert_ne!(first, second);
        for annotated in [&first, &second] {
            let (meta, statement) = annotated.split_once("*/ ").unwrap();
            assert_eq!(statement, sql);
            let fields: Vec<_> = meta.split_ascii_whitespace().collect();
            assert_eq!(fields.len(), 4);
            assert_eq!(fields[0], "/*REPLAY.META");
            assert_eq!(fields[1], case);
            assert_eq!(fields[2], context.task_id().unwrap().to_string());
            assert!(ContextId::parse_str(fields[3]).is_ok());
        }
    }
}
