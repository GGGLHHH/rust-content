//! 跨 content / object 几张表的**合并语句**:一条 SQL 做完 [`stepwise`](super::stepwise) 里好几个仓储方法的事。
//! [`PgObjectRepo`](super::PgObjectRepo) 覆盖端口默认实现时用。
//!
//! 两条写语句([`create_upload`]、[`settle_upload`])只是**快路径**:要么整条成功,要么整条回滚、返回 `None`,
//! 由调用方退回逐步写法重做。所以「元数据写不进去不致命」「撞 key 时内容行留下」这些只在逐步写法里实现一次。

use sea_query::{
    CommonTableExpression, Condition, Expr, ExprTrait, Iden, IntoIden, JoinType, Order,
    PostgresQueryBuilder, Query, SelectStatement, SubQueryStatement, WithClause,
};
use sea_query_sqlx::SqlxBinder;
use sqlx::postgres::PgRow;
use sqlx::{AssertSqlSafe, Error, FromRow, PgPool};
use uuid::Uuid;

use super::pg_rows::{ContentMetadataRecord, ContentRecord, ObjectRecord};
use super::pg_tables::{ContentMetadataTable, ContentTable, ObjectTable};
use super::upload::{NewUpload, UploadRows, UploadSettlement};
use super::{pg_rows, pg_support};
use crate::content_error::ContentError;
use crate::content_scope::ContentScope;
use crate::content_status::ContentStatus;
use crate::object_status::ObjectStatus;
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

/// 上传开账:内容行、对象行(和声明的内容元数据)一条语句建好。
///
/// `Ok(None)` = 库拒绝了这条语句(撞存活 key、某个值存不进去),什么都没写。连不上库、提交失败则直接报错:
/// 开账不是幂等的,这时重做可能建出两条内容。
pub(super) async fn create_upload(
    pool: &PgPool,
    scope: ContentScope,
    upload: NewUpload,
    by: Option<&str>,
) -> Result<Option<UploadRows>, ContentError> {
    let mut tx = pg_support::scoped_tx(pool, scope).await?;
    let content_id = Uuid::now_v7();
    let mut with = WithClause::new();
    let insert_content = pg_rows::insert_content(content_id, scope, upload.content.clone(), by);
    with.cte(named(CONTENT_ROW, insert_content));
    let (object, metadata) = upload.into_children(scope, content_id);
    let insert_object = pg_rows::insert_object(Uuid::now_v7(), scope, object, by);
    with.cte(named(OBJECT_ROW, insert_object));
    if let Some(metadata) = metadata {
        let upsert = pg_rows::upsert_content_metadata(scope, metadata, from(CONTENT_ROW));
        with.cte(named("content_metadata_row", upsert));
    }
    let (sql, values) = with
        .query(select_both_rows())
        .build_sqlx(PostgresQueryBuilder);
    let row: PgRow = match sqlx::query_with(AssertSqlSafe(sql), values)
        .fetch_one(&mut *tx)
        .await
    {
        Ok(row) => row,
        Err(Error::Database(error)) => {
            // 撞 key 是调用方会遇到的正常结果,不算快路径出了问题。
            if !error.is_unique_violation() {
                warn_fallback("create_upload", error.code().as_deref());
            }
            return Ok(None);
        }
        Err(error) => return Err(pg_support::internal(error)),
    };
    let rows = upload_rows(&row)?;
    tx.commit().await.map_err(pg_support::internal)?;
    Ok(Some(rows))
}

/// 上传销账:翻对象、写对象元数据、翻内容、写内容元数据,一条语句。
///
/// `Ok(None)` = 没做成,什么都没写:对象 / 内容不在了,或者语句、提交出了错。重做是安全的(翻状态、upsert 都是幂等的),
/// 所以任何失败都交给逐步写法 —— 元数据的错误在那里不致命,别的错误在那里照样会报出来。
///
/// 两处内容 id 对不上(直接调端口才会有)也退回:这条语句只验 `content_id` 那一行,拿另一个 id 去写元数据就绕过了作用域检查
/// (FK 不受 RLS 约束,能挂到别的租户的内容上);逐步写法按元数据自己的 id 验父行。
///
/// 语句里的先后和逐步写法一样:内容行只在对象行翻成了之后才翻(`exists (对象那一步)`),两行加锁的顺序因此固定。
pub(super) async fn settle_upload(
    pool: &PgPool,
    scope: ContentScope,
    settlement: UploadSettlement,
    by: Option<&str>,
) -> Result<Option<UploadRows>, ContentError> {
    let UploadSettlement {
        content_id,
        object_metadata,
        content_metadata,
        at,
    } = settlement;
    if content_metadata
        .as_ref()
        .is_some_and(|metadata| metadata.content_id != content_id)
    {
        return Ok(None);
    }
    let mut tx = pg_support::scoped_tx(pool, scope).await?;
    let object_id = object_metadata.object_id;
    let file_size = object_metadata.size_bytes;

    let mut settle_object =
        pg_rows::update_object_status(scope, object_id, ObjectStatus::Uploaded, at, by);
    settle_object.returning(Query::returning().columns(pg_rows::object_columns()));
    let mut settle_content =
        pg_rows::update_content_status(scope, content_id, ContentStatus::Uploaded, at, by);
    settle_content
        .and_where(exists(OBJECT_ROW))
        .returning(Query::returning().columns(pg_rows::content_columns()));
    let write_content_metadata: SubQueryStatement = match content_metadata {
        Some(metadata) => {
            pg_rows::upsert_content_metadata(scope, metadata, from(CONTENT_ROW)).into()
        }
        None => Query::update()
            .table(ContentMetadataTable::Table)
            .value(ContentMetadataTable::FileSize, file_size)
            .value(ContentMetadataTable::UpdatedAt, at)
            .and_where(Expr::col(ContentMetadataTable::ContentId).eq(content_id))
            .and_where(pg_support::scope_condition(
                ContentMetadataTable::TenantId,
                scope,
            ))
            .and_where(exists(CONTENT_ROW))
            .to_owned()
            .into(),
    };
    let (sql, values) = WithClause::new()
        .cte(named(OBJECT_ROW, settle_object))
        .cte(named(
            "object_metadata_row",
            pg_rows::upsert_object_metadata(scope, object_metadata, from(OBJECT_ROW)),
        ))
        .cte(named(CONTENT_ROW, settle_content))
        .cte(named("content_metadata_row", write_content_metadata))
        .to_owned()
        .query(select_both_rows())
        .build_sqlx(PostgresQueryBuilder);
    let row: Option<PgRow> = match sqlx::query_with(AssertSqlSafe(sql), values)
        .fetch_optional(&mut *tx)
        .await
    {
        Ok(row) => row,
        Err(error) => {
            let code = error.as_database_error().and_then(|error| error.code());
            warn_fallback("settle_upload", code.as_deref());
            return Ok(None);
        }
    };
    let Some(row) = row else {
        return Ok(None);
    };
    let rows = upload_rows(&row)?;
    if tx.commit().await.is_err() {
        warn_fallback("settle_upload", None);
        return Ok(None);
    }
    Ok(Some(rows))
}

/// 合并写语句里内容行 / 对象行那两步的名字。
const CONTENT_ROW: &str = "content_row";
const OBJECT_ROW: &str = "object_row";

/// 给一步写操作起名,放进 `WITH`。
fn named(name: &'static str, statement: impl Into<SubQueryStatement>) -> CommonTableExpression {
    CommonTableExpression::new()
        .table_name(name)
        .query(statement)
        .to_owned()
}

/// `… FROM {step}`:那一步写出了行才有行。
fn from(step: &'static str) -> SelectStatement {
    Query::select().from(step).to_owned()
}

/// `EXISTS (SELECT 1 FROM {step})`。
fn exists(step: &'static str) -> Expr {
    Expr::exists(from(step).expr(Expr::val(1)).to_owned())
}

/// 取回内容行和对象行(对象的列带前缀);少了哪一行都没有结果。
fn select_both_rows() -> SelectStatement {
    let mut select = from(CONTENT_ROW);
    select
        .columns(pg_rows::content_columns().map(|column| (CONTENT_ROW, column)))
        .join(JoinType::CrossJoin, OBJECT_ROW, Condition::all());
    prefixed_columns(
        &mut select,
        OBJECT_ROW,
        pg_rows::object_columns(),
        ObjectRecord::PREFIX,
    );
    select
}

/// [`select_both_rows`] 的一行 → 两个实体。
fn upload_rows(row: &PgRow) -> Result<UploadRows, ContentError> {
    let content = ContentRecord::from_row(row).map_err(pg_support::internal)?;
    let object = ObjectRecord::from_prefixed(row)
        .map_err(pg_support::internal)?
        .ok_or(ContentError::NotFound)?;
    Ok(UploadRows {
        content: content.into_entity()?,
        object: object.into_entity()?,
    })
}

/// 合并语句没做成、要退回逐步写法:留一条日志(平时不该有,常出现说明快路径用不上)。
/// 只记 SQLSTATE:错误消息里可能带着用户数据。
fn warn_fallback(operation: &'static str, sqlstate: Option<&str>) {
    tracing::warn!(operation, sqlstate, "合并写语句没做成,退回逐步写");
}
