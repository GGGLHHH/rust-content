//! 对象仓储的 Postgres 实现 —— sea-query 构建 + sqlx 执行(app 注入的 pool,search_path=content)。
//! 每个方法一个事务、先设作用域上下文再查,见 [`pg_support`](super::pg_support)。
//! 镜像 idm 的 sea-query 习语:RETURNING 取建后实体、`ON CONFLICT DO UPDATE` upsert 元数据、
//! `= ANY($1)` 批量、`AND deleted_at IS NULL` 软删过滤。
//! 时间戳一律显式写调用方传入的值(同 [`PgContentRepo`](super::PgContentRepo)),不靠 DB 默认值 / 触发器。
//! 撞存活唯一索引 (storage_backend_name, object_key) → `Conflict`。

use async_trait::async_trait;
use sea_query::{Expr, ExprTrait, Order, PostgresQueryBuilder, Query};
use sea_query_sqlx::SqlxBinder;
use serde_json::Value;
use sqlx::postgres::{PgQueryResult, PgRow};
use sqlx::{AssertSqlSafe, PgPool};
use time::OffsetDateTime;
use uuid::Uuid;

use super::content_repo::ContentRepo;
use super::object_repo::{NewObject, ObjectLocation, ObjectRepo};
use super::pg_rows::ObjectRecord;
use super::pg_tables::{ContentTable, ObjectMetadataTable, ObjectTable};
use super::{pg_merged, pg_rows, pg_support};
use crate::content_error::ContentError;
use crate::content_scope::ContentScope;
use crate::object_status::ObjectStatus;
use crate::opened_content::OpenedContent;
use crate::types::{Object, ObjectMetadata};

/// object_metadata 表查询行(字段与 `object_metadata_columns` 一一对应;tenant_id 不查)。
#[derive(sqlx::FromRow)]
struct ObjectMetadataRecord {
    object_id: Uuid,
    size_bytes: Option<i64>,
    mime_type: Option<String>,
    etag: Option<String>,
    metadata: Value,
    created_at: OffsetDateTime,
    updated_at: OffsetDateTime,
}

impl ObjectMetadataRecord {
    fn into_entity(self) -> ObjectMetadata {
        ObjectMetadata {
            object_id: self.object_id,
            size_bytes: self.size_bytes,
            mime_type: self.mime_type,
            etag: self.etag,
            metadata: self.metadata,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

/// object_metadata 的 SELECT 列(tenant_id 不上公开类型)。
fn object_metadata_columns() -> [ObjectMetadataTable; 7] {
    [
        ObjectMetadataTable::ObjectId,
        ObjectMetadataTable::SizeBytes,
        ObjectMetadataTable::MimeType,
        ObjectMetadataTable::Etag,
        ObjectMetadataTable::Metadata,
        ObjectMetadataTable::CreatedAt,
        ObjectMetadataTable::UpdatedAt,
    ]
}

/// [`ObjectRepo`] 的 Postgres 实现。`Clone` 只复制连接池句柄。连接账号的要求同 [`PgContentRepo`](super::PgContentRepo)。
#[derive(Clone, Debug)]
pub struct PgObjectRepo {
    pool: PgPool,
}

impl PgObjectRepo {
    /// 用应用注入的连接池建仓储。
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl ObjectRepo for PgObjectRepo {
    #[tracing::instrument(name = "pg.object.create", skip_all)]
    async fn create(
        &self,
        scope: ContentScope,
        object: NewObject,
        by: Option<&str>,
    ) -> Result<Object, ContentError> {
        let mut tx = pg_support::scoped_tx(&self.pool, scope).await?;
        // 先验父 content 在本作用域存活:object.content_id 的 FK 检查不受 RLS 约束,
        // 不验就能把对象挂到别的租户 / 个人作用域的 content 下;不存在的父行也该是 NotFound 而不是 FK 报 500。
        //
        // **`FOR SHARE` 锁住父行到本事务结束**,堵「检查通过 → 并发软删提交 → 插入」的竞态。
        // 软删是改非键列的 UPDATE,拿的是 `FOR NO KEY UPDATE` 行锁;插 object 时 FK 检查只拿 `FOR KEY SHARE`,
        // 和它不冲突,挡不住。`FOR SHARE` 是和 `FOR NO KEY UPDATE` 冲突的最弱一级:
        // 软删在先 → 这里等它提交,READ COMMITTED 下重查最新版本发现 deleted_at 非空 → 不返回行 → NotFound;
        // 这里在先 → 软删等本事务提交后再删(等价于「先建对象、后删内容」的串行顺序)。
        // 不用 `FOR NO KEY UPDATE`:它和自己冲突,同一 content 下并发建对象会被无谓串行化;`FOR SHARE` 之间互相兼容。
        let (sql, values) = Query::select()
            .expr(Expr::val(1))
            .from(ContentTable::Table)
            .and_where(Expr::col(ContentTable::Id).eq(object.content_id))
            .and_where(pg_support::scope_condition(ContentTable::TenantId, scope))
            .and_where(Expr::col(ContentTable::DeletedAt).is_null())
            .lock_shared()
            .build_sqlx(PostgresQueryBuilder);
        let parent: Option<PgRow> = sqlx::query_with(AssertSqlSafe(sql), values)
            .fetch_optional(&mut *tx)
            .await
            .map_err(pg_support::internal)?;
        parent.ok_or(ContentError::NotFound)?;
        let id = Uuid::now_v7();
        let (sql, values) = Query::insert()
            .into_table(ObjectTable::Table)
            .columns([
                ObjectTable::Id,
                ObjectTable::TenantId,
                ObjectTable::ContentId,
                ObjectTable::StorageBackendName,
                ObjectTable::StorageClass,
                ObjectTable::ObjectKey,
                ObjectTable::FileName,
                ObjectTable::Version,
                ObjectTable::ObjectType,
                ObjectTable::Status,
                ObjectTable::CreatedBy,
                ObjectTable::CreatedAt,
                ObjectTable::UpdatedBy,
                ObjectTable::UpdatedAt,
            ])
            .values_panic([
                id.into(),
                scope.tenant_id().into(),
                object.content_id.into(),
                object.storage_backend_name.into(),
                object.storage_class.into(),
                object.object_key.into(),
                object.file_name.into(),
                1i32.into(),
                object.object_type.into(),
                ObjectStatus::Created.as_str().to_owned().into(),
                by.map(str::to_owned).into(),
                object.created_at.into(),
                by.map(str::to_owned).into(),
                object.created_at.into(),
            ])
            .returning(Query::returning().columns(pg_rows::object_columns()))
            .build_sqlx(PostgresQueryBuilder);
        let row: ObjectRecord = sqlx::query_as_with(AssertSqlSafe(sql), values)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| {
                pg_support::map_unique(error, "object_key already exists for storage backend")
            })?;
        tx.commit().await.map_err(pg_support::internal)?;
        row.into_entity()
    }

    #[tracing::instrument(name = "pg.object.get", skip_all)]
    async fn get(&self, scope: ContentScope, id: Uuid) -> Result<Object, ContentError> {
        let mut tx = pg_support::scoped_tx(&self.pool, scope).await?;
        let (sql, values) = Query::select()
            .columns(pg_rows::object_columns())
            .from(ObjectTable::Table)
            .and_where(Expr::col(ObjectTable::Id).eq(id))
            .and_where(pg_support::scope_condition(ObjectTable::TenantId, scope))
            .and_where(Expr::col(ObjectTable::DeletedAt).is_null())
            .build_sqlx(PostgresQueryBuilder);
        let row: Option<ObjectRecord> = sqlx::query_as_with(AssertSqlSafe(sql), values)
            .fetch_optional(&mut *tx)
            .await
            .map_err(pg_support::internal)?;
        pg_support::finish_read(tx);
        row.ok_or(ContentError::NotFound)?.into_entity()
    }

    #[tracing::instrument(name = "pg.object.list_by_content", skip_all)]
    async fn list_by_content(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<Vec<Object>, ContentError> {
        let mut tx = pg_support::scoped_tx(&self.pool, scope).await?;
        let (sql, values) = Query::select()
            .columns(pg_rows::object_columns())
            .from(ObjectTable::Table)
            .and_where(pg_support::scope_condition(ObjectTable::TenantId, scope))
            .and_where(Expr::col(ObjectTable::ContentId).eq(content_id))
            .and_where(Expr::col(ObjectTable::DeletedAt).is_null())
            .order_by(ObjectTable::Id, Order::Asc)
            .build_sqlx(PostgresQueryBuilder);
        let rows: Vec<ObjectRecord> = sqlx::query_as_with(AssertSqlSafe(sql), values)
            .fetch_all(&mut *tx)
            .await
            .map_err(pg_support::internal)?;
        pg_support::finish_read(tx);
        rows.into_iter().map(ObjectRecord::into_entity).collect()
    }

    #[tracing::instrument(name = "pg.object.get_by_location", skip_all)]
    async fn get_by_location(
        &self,
        scope: ContentScope,
        location: &ObjectLocation,
    ) -> Result<Object, ContentError> {
        let mut tx = pg_support::scoped_tx(&self.pool, scope).await?;
        let (sql, values) = Query::select()
            .columns(pg_rows::object_columns())
            .from(ObjectTable::Table)
            .and_where(Expr::col(ObjectTable::ObjectKey).eq(location.object_key.as_str()))
            .and_where(
                Expr::col(ObjectTable::StorageBackendName)
                    .eq(location.storage_backend_name.as_str()),
            )
            .and_where(pg_support::scope_condition(ObjectTable::TenantId, scope))
            .and_where(Expr::col(ObjectTable::DeletedAt).is_null())
            .build_sqlx(PostgresQueryBuilder);
        let row: Option<ObjectRecord> = sqlx::query_as_with(AssertSqlSafe(sql), values)
            .fetch_optional(&mut *tx)
            .await
            .map_err(pg_support::internal)?;
        pg_support::finish_read(tx);
        row.ok_or(ContentError::NotFound)?.into_entity()
    }

    #[tracing::instrument(name = "pg.object.set_status", skip_all)]
    async fn set_status(
        &self,
        scope: ContentScope,
        id: Uuid,
        status: ObjectStatus,
        at: OffsetDateTime,
        by: Option<&str>,
    ) -> Result<(), ContentError> {
        let mut tx = pg_support::scoped_tx(&self.pool, scope).await?;
        let (sql, values) = Query::update()
            .table(ObjectTable::Table)
            .value(ObjectTable::Status, status.as_str().to_owned())
            .value(ObjectTable::UpdatedBy, by.map(str::to_owned))
            .value(ObjectTable::UpdatedAt, at)
            .and_where(Expr::col(ObjectTable::Id).eq(id))
            .and_where(pg_support::scope_condition(ObjectTable::TenantId, scope))
            .and_where(Expr::col(ObjectTable::DeletedAt).is_null())
            .build_sqlx(PostgresQueryBuilder);
        let result: PgQueryResult = sqlx::query_with(AssertSqlSafe(sql), values)
            .execute(&mut *tx)
            .await
            .map_err(pg_support::internal)?;
        tx.commit().await.map_err(pg_support::internal)?;
        if result.rows_affected() == 0 {
            return Err(ContentError::NotFound);
        }
        Ok(())
    }

    #[tracing::instrument(name = "pg.object.soft_delete", skip_all)]
    async fn soft_delete(
        &self,
        scope: ContentScope,
        id: Uuid,
        at: OffsetDateTime,
        by: Option<&str>,
    ) -> Result<(), ContentError> {
        let mut tx = pg_support::scoped_tx(&self.pool, scope).await?;
        let (sql, values) = Query::update()
            .table(ObjectTable::Table)
            .value(ObjectTable::DeletedAt, at)
            .value(ObjectTable::UpdatedBy, by.map(str::to_owned))
            .value(ObjectTable::UpdatedAt, at)
            .and_where(Expr::col(ObjectTable::Id).eq(id))
            .and_where(pg_support::scope_condition(ObjectTable::TenantId, scope))
            .and_where(Expr::col(ObjectTable::DeletedAt).is_null())
            .build_sqlx(PostgresQueryBuilder);
        let result: PgQueryResult = sqlx::query_with(AssertSqlSafe(sql), values)
            .execute(&mut *tx)
            .await
            .map_err(pg_support::internal)?;
        tx.commit().await.map_err(pg_support::internal)?;
        if result.rows_affected() == 0 {
            return Err(ContentError::NotFound);
        }
        Ok(())
    }

    #[tracing::instrument(name = "pg.object.set_metadata", skip_all)]
    async fn set_metadata(
        &self,
        scope: ContentScope,
        metadata: ObjectMetadata,
    ) -> Result<(), ContentError> {
        let mut tx = pg_support::scoped_tx(&self.pool, scope).await?;
        // 一条语句,规则同 content_metadata:父对象在本作用域存活才写得进去,否则 0 行 → NotFound。
        let parent = Query::select()
            .from(ObjectTable::Table)
            .and_where(Expr::col(ObjectTable::Id).eq(metadata.object_id))
            .and_where(pg_support::scope_condition(ObjectTable::TenantId, scope))
            .and_where(Expr::col(ObjectTable::DeletedAt).is_null())
            .to_owned();
        let (sql, values) = pg_rows::upsert_object_metadata(scope, metadata, parent)
            .build_sqlx(PostgresQueryBuilder);
        let result: PgQueryResult = sqlx::query_with(AssertSqlSafe(sql), values)
            .execute(&mut *tx)
            .await
            .map_err(pg_support::internal)?;
        tx.commit().await.map_err(pg_support::internal)?;
        if result.rows_affected() == 0 {
            return Err(ContentError::NotFound);
        }
        Ok(())
    }

    #[tracing::instrument(name = "pg.object.get_metadata", skip_all)]
    async fn get_metadata(
        &self,
        scope: ContentScope,
        object_id: Uuid,
    ) -> Result<ObjectMetadata, ContentError> {
        let mut tx = pg_support::scoped_tx(&self.pool, scope).await?;
        let (sql, values) = Query::select()
            .columns(object_metadata_columns())
            .from(ObjectMetadataTable::Table)
            .and_where(Expr::col(ObjectMetadataTable::ObjectId).eq(object_id))
            .and_where(pg_support::scope_condition(
                ObjectMetadataTable::TenantId,
                scope,
            ))
            .build_sqlx(PostgresQueryBuilder);
        let row: Option<ObjectMetadataRecord> = sqlx::query_as_with(AssertSqlSafe(sql), values)
            .fetch_optional(&mut *tx)
            .await
            .map_err(pg_support::internal)?;
        pg_support::finish_read(tx);
        Ok(row.ok_or(ContentError::NotFound)?.into_entity())
    }

    #[tracing::instrument(name = "pg.object.open_content", skip_all)]
    async fn open_content(
        &self,
        _contents: &dyn ContentRepo,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<OpenedContent, ContentError> {
        pg_merged::open_content(&self.pool, scope, content_id).await
    }

    #[tracing::instrument(name = "pg.object.open_content_without_metadata", skip_all)]
    async fn open_content_without_metadata(
        &self,
        _contents: &dyn ContentRepo,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<OpenedContent, ContentError> {
        pg_merged::open_content_without_metadata(&self.pool, scope, content_id).await
    }
}
