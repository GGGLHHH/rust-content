//! 跨 content / object 几张表的**合并语句**:一条 SQL 做完 [`stepwise`](super::stepwise) 里好几个仓储方法的事。
//! [`PgObjectRepo`](super::PgObjectRepo) 覆盖端口默认实现时用。

use sea_query::{
    Condition, Expr, ExprTrait, Iden, IntoIden, Order, PostgresQueryBuilder, Query, SelectStatement,
};
use sea_query_sqlx::SqlxBinder;
use sqlx::postgres::PgRow;
use sqlx::{AssertSqlSafe, FromRow, PgPool};
use uuid::Uuid;

use super::pg_rows::{ContentMetadataRecord, ContentRecord, ObjectRecord};
use super::pg_tables::{ContentMetadataTable, ContentTable, ObjectTable};
use super::{pg_rows, pg_support};
use crate::content_error::ContentError;
use crate::content_scope::ContentScope;
use crate::opened_content::OpenedContent;
use crate::types::Object;

/// 内容行左连元数据(至多一行)和存活对象(按 id asc),一条 SQL、一个快照。
///
/// 每个对象占一行,内容和元数据的列在各行里重复(绝大多数内容只有一个对象)。挑哪个对象、状态允不允许读都不写进 SQL,
/// 由 [`OpenedContent`] 判:规则只有一份。三张表各写各的作用域条件(和分三次查一样),RLS 也各管各的。
///
/// 元数据那一行解不出来(标签里有 NULL、数字超出范围,手工改库才会有)不算打开失败,交给 [`OpenedContent`] 等用到时再报。
pub(super) async fn open_content(
    pool: &PgPool,
    scope: ContentScope,
    content_id: Uuid,
) -> Result<OpenedContent, ContentError> {
    let mut select = content_with_objects(scope, content_id);
    prefixed_columns(
        &mut select,
        ContentMetadataTable::Table,
        pg_rows::content_metadata_columns(),
        ContentMetadataRecord::PREFIX,
    );
    select.left_join(
        ContentMetadataTable::Table,
        Condition::all()
            .add(
                Expr::col((ContentMetadataTable::Table, ContentMetadataTable::ContentId))
                    .eq(Expr::col((ContentTable::Table, ContentTable::Id))),
            )
            .add(pg_support::scope_condition(
                (ContentMetadataTable::Table, ContentMetadataTable::TenantId),
                scope,
            )),
    );
    let rows = fetch_rows(pool, scope, &select).await?;
    let first = rows.first().ok_or(ContentError::NotFound)?;
    let metadata = ContentMetadataRecord::from_prefixed(first)
        .map_err(pg_support::internal)
        .and_then(|row| row.ok_or(ContentError::NotFound))
        .map(ContentMetadataRecord::into_entity);
    Ok(assemble_opened(&rows)?.with_metadata(metadata))
}

/// 同 [`open_content`],不连元数据表:自由表单可以很大,用不到就别让库读出来、传回来。
pub(super) async fn open_content_without_metadata(
    pool: &PgPool,
    scope: ContentScope,
    content_id: Uuid,
) -> Result<OpenedContent, ContentError> {
    let select = content_with_objects(scope, content_id);
    assemble_opened(&fetch_rows(pool, scope, &select).await?)
}

/// 内容行左连存活对象(按 id asc);对象的列带前缀。
fn content_with_objects(scope: ContentScope, content_id: Uuid) -> SelectStatement {
    let mut select = Query::select();
    select.columns(pg_rows::content_columns().map(|column| (ContentTable::Table, column)));
    prefixed_columns(
        &mut select,
        ObjectTable::Table,
        pg_rows::object_columns(),
        ObjectRecord::PREFIX,
    );
    let content_id_column = || Expr::col((ContentTable::Table, ContentTable::Id));
    select
        .from(ContentTable::Table)
        .left_join(
            ObjectTable::Table,
            Condition::all()
                .add(
                    Expr::col((ObjectTable::Table, ObjectTable::ContentId)).eq(content_id_column()),
                )
                .add(pg_support::scope_condition(
                    (ObjectTable::Table, ObjectTable::TenantId),
                    scope,
                ))
                .add(Expr::col((ObjectTable::Table, ObjectTable::DeletedAt)).is_null()),
        )
        .and_where(content_id_column().eq(content_id))
        .and_where(pg_support::scope_condition(
            (ContentTable::Table, ContentTable::TenantId),
            scope,
        ))
        .and_where(Expr::col((ContentTable::Table, ContentTable::DeletedAt)).is_null())
        .order_by((ObjectTable::Table, ObjectTable::Id), Order::Asc);
    select
}

/// 在作用域事务里跑一条查询,取回全部行。
async fn fetch_rows(
    pool: &PgPool,
    scope: ContentScope,
    select: &SelectStatement,
) -> Result<Vec<PgRow>, ContentError> {
    let mut tx = pg_support::scoped_tx(pool, scope).await?;
    let (sql, values) = select.build_sqlx(PostgresQueryBuilder);
    let rows: Vec<PgRow> = sqlx::query_with(AssertSqlSafe(sql), values)
        .fetch_all(&mut *tx)
        .await
        .map_err(pg_support::internal)?;
    pg_support::finish_read(tx);
    Ok(rows)
}

/// 把 [`content_with_objects`] 的结果组装起来:内容取自第一行,一行一个对象;一行都没有 = 看不见这条内容。
fn assemble_opened(rows: &[PgRow]) -> Result<OpenedContent, ContentError> {
    let first = rows.first().ok_or(ContentError::NotFound)?;
    let content = ContentRecord::from_row(first)
        .map_err(pg_support::internal)?
        .into_entity()?;
    let objects: Result<Vec<Object>, ContentError> = rows
        .iter()
        .filter_map(|row| ObjectRecord::from_prefixed(row).transpose())
        .map(|record| record.map_err(pg_support::internal)?.into_entity())
        .collect();
    OpenedContent::try_new(content, objects)
}

/// 选出 `表.列 AS {prefix}{列}`:几张表的列并排取回时会撞名,主表之外的带上前缀。
fn prefixed_columns<T: Iden, const N: usize>(
    select: &mut SelectStatement,
    table: impl IntoIden,
    columns: [T; N],
    prefix: &str,
) {
    let table = table.into_iden();
    for column in columns {
        let alias = format!("{prefix}{}", column.unquoted());
        select.expr_as(Expr::col((table.clone(), column)), alias);
    }
}
