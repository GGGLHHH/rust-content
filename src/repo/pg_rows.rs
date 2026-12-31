//! 两个 PG 仓储共用的行:查询行结构体(`*Record`)、列清单,以及建 / 写这些行的语句。
//! 单表方法和跨表的合并语句用同一份定义,列加了减了只改这里。

use sea_query::{
    Expr, ExprTrait, InsertStatement, OnConflict, Query, SelectStatement, UpdateStatement,
};
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{Error, Row};
use time::OffsetDateTime;
use uuid::Uuid;

use super::content_repo::NewContent;
use super::object_repo::NewObject;
use super::pg_support;
use super::pg_tables::{ContentMetadataTable, ContentTable, ObjectMetadataTable, ObjectTable};
use crate::content_error::ContentError;
use crate::content_scope::ContentScope;
use crate::content_status::ContentStatus;
use crate::object_status::ObjectStatus;
use crate::types::{Content, ContentMetadata, Object, ObjectMetadata};

/// content 表查询行(status 取 String,转实体时解析成枚举;deleted_at / 审计列不查)。
#[derive(sqlx::FromRow)]
pub(super) struct ContentRecord {
    id: Uuid,
    tenant_id: Option<Uuid>,
    owner_id: Uuid,
    owner_type: Option<String>,
    name: Option<String>,
    description: Option<String>,
    document_type: Option<String>,
    status: String,
    derivation_type: Option<String>,
    created_at: OffsetDateTime,
    updated_at: OffsetDateTime,
}

impl ContentRecord {
    pub(super) fn into_entity(self) -> Result<Content, ContentError> {
        Ok(Content {
            id: self.id,
            tenant_id: self.tenant_id,
            owner_id: self.owner_id,
            owner_type: self.owner_type,
            name: self.name,
            description: self.description,
            document_type: self.document_type,
            status: self.status.parse()?,
            derivation_type: self.derivation_type,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

/// content 表的 SELECT/RETURNING 公共列。
pub(super) fn content_columns() -> [ContentTable; 11] {
    [
        ContentTable::Id,
        ContentTable::TenantId,
        ContentTable::OwnerId,
        ContentTable::OwnerType,
        ContentTable::Name,
        ContentTable::Description,
        ContentTable::DocumentType,
        ContentTable::Status,
        ContentTable::DerivationType,
        ContentTable::CreatedAt,
        ContentTable::UpdatedAt,
    ]
}

/// content_metadata 表查询行(字段与 [`content_metadata_columns`] 一一对应;tenant_id 不查)。
#[derive(sqlx::FromRow)]
pub(super) struct ContentMetadataRecord {
    content_id: Uuid,
    tags: Vec<String>,
    file_size: Option<i64>,
    file_name: Option<String>,
    mime_type: Option<String>,
    checksum: Option<String>,
    checksum_algorithm: Option<String>,
    metadata: Value,
    created_at: OffsetDateTime,
    updated_at: OffsetDateTime,
}

impl ContentMetadataRecord {
    pub(super) fn into_entity(self) -> ContentMetadata {
        ContentMetadata {
            content_id: self.content_id,
            tags: self.tags,
            file_size: self.file_size,
            file_name: self.file_name,
            mime_type: self.mime_type,
            checksum: self.checksum,
            checksum_algorithm: self.checksum_algorithm,
            metadata: self.metadata,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

impl ContentMetadataRecord {
    /// 和别的表并排取回时,列名前加的前缀。
    pub(super) const PREFIX: &'static str = "metadata_";

    /// 从左连的结果里取(列名带 [`Self::PREFIX`]);没连上(各列都是 NULL)→ `None`。
    pub(super) fn from_prefixed(row: &PgRow) -> Result<Option<Self>, Error> {
        let Some(content_id) = row.try_get("metadata_content_id")? else {
            return Ok(None);
        };
        Ok(Some(Self {
            content_id,
            tags: row.try_get("metadata_tags")?,
            file_size: row.try_get("metadata_file_size")?,
            file_name: row.try_get("metadata_file_name")?,
            mime_type: row.try_get("metadata_mime_type")?,
            checksum: row.try_get("metadata_checksum")?,
            checksum_algorithm: row.try_get("metadata_checksum_algorithm")?,
            metadata: row.try_get("metadata_metadata")?,
            created_at: row.try_get("metadata_created_at")?,
            updated_at: row.try_get("metadata_updated_at")?,
        }))
    }
}

/// content_metadata 的 SELECT 列(tenant_id 不上公开类型)。
pub(super) fn content_metadata_columns() -> [ContentMetadataTable; 10] {
    [
        ContentMetadataTable::ContentId,
        ContentMetadataTable::Tags,
        ContentMetadataTable::FileSize,
        ContentMetadataTable::FileName,
        ContentMetadataTable::MimeType,
        ContentMetadataTable::Checksum,
        ContentMetadataTable::ChecksumAlgorithm,
        ContentMetadataTable::Metadata,
        ContentMetadataTable::CreatedAt,
        ContentMetadataTable::UpdatedAt,
    ]
}

/// object 表查询行(status 取 String,转实体时解析成枚举;tenant_id / deleted_at / 审计列不查)。
#[derive(sqlx::FromRow)]
pub(super) struct ObjectRecord {
    id: Uuid,
    content_id: Uuid,
    storage_backend_name: String,
    storage_class: Option<String>,
    object_key: String,
    file_name: Option<String>,
    version: i32,
    object_type: Option<String>,
    status: String,
    created_at: OffsetDateTime,
    updated_at: OffsetDateTime,
}

impl ObjectRecord {
    pub(super) fn into_entity(self) -> Result<Object, ContentError> {
        Ok(Object {
            id: self.id,
            content_id: self.content_id,
            storage_backend_name: self.storage_backend_name,
            storage_class: self.storage_class,
            object_key: self.object_key,
            file_name: self.file_name,
            version: self.version,
            object_type: self.object_type,
            status: self.status.parse()?,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

impl ObjectRecord {
    /// 和别的表并排取回时,列名前加的前缀。
    pub(super) const PREFIX: &'static str = "object_";

    /// 从左连的结果里取(列名带 [`Self::PREFIX`]);没连上(各列都是 NULL)→ `None`。
    pub(super) fn from_prefixed(row: &PgRow) -> Result<Option<Self>, Error> {
        let Some(id) = row.try_get("object_id")? else {
            return Ok(None);
        };
        Ok(Some(Self {
            id,
            content_id: row.try_get("object_content_id")?,
            storage_backend_name: row.try_get("object_storage_backend_name")?,
            storage_class: row.try_get("object_storage_class")?,
            object_key: row.try_get("object_object_key")?,
            file_name: row.try_get("object_file_name")?,
            version: row.try_get("object_version")?,
            object_type: row.try_get("object_object_type")?,
            status: row.try_get("object_status")?,
            created_at: row.try_get("object_created_at")?,
            updated_at: row.try_get("object_updated_at")?,
        }))
    }
}

/// object 表的 SELECT/RETURNING 公共列。
pub(super) fn object_columns() -> [ObjectTable; 11] {
    [
        ObjectTable::Id,
        ObjectTable::ContentId,
        ObjectTable::StorageBackendName,
        ObjectTable::StorageClass,
        ObjectTable::ObjectKey,
        ObjectTable::FileName,
        ObjectTable::Version,
        ObjectTable::ObjectType,
        ObjectTable::Status,
        ObjectTable::CreatedAt,
        ObjectTable::UpdatedAt,
    ]
}

/// 建一行内容(status=Created),RETURNING 公共列。
pub(super) fn insert_content(
    id: Uuid,
    scope: ContentScope,
    content: NewContent,
    by: Option<&str>,
) -> InsertStatement {
    Query::insert()
        .into_table(ContentTable::Table)
        .columns([
            ContentTable::Id,
            ContentTable::TenantId,
            ContentTable::OwnerId,
            ContentTable::OwnerType,
            ContentTable::Name,
            ContentTable::Description,
            ContentTable::DocumentType,
            ContentTable::Status,
            ContentTable::DerivationType,
            ContentTable::CreatedBy,
            ContentTable::CreatedAt,
            ContentTable::UpdatedBy,
            ContentTable::UpdatedAt,
        ])
        .values_panic([
            id.into(),
            scope.tenant_id().into(),
            content.owner_id.into(),
            content.owner_type.into(),
            content.name.into(),
            content.description.into(),
            content.document_type.into(),
            ContentStatus::Created.as_str().to_owned().into(),
            content.derivation_type.into(),
            by.map(str::to_owned).into(),
            content.created_at.into(),
            by.map(str::to_owned).into(),
            content.created_at.into(),
        ])
        .returning(Query::returning().columns(content_columns()))
        .to_owned()
}

/// 建一行对象(version=1,status=Created),RETURNING 公共列。
pub(super) fn insert_object(
    id: Uuid,
    scope: ContentScope,
    object: NewObject,
    by: Option<&str>,
) -> InsertStatement {
    Query::insert()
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
        .returning(Query::returning().columns(object_columns()))
        .to_owned()
}

/// 给本作用域的一条存活内容置状态。
pub(super) fn update_content_status(
    scope: ContentScope,
    id: Uuid,
    status: ContentStatus,
    at: OffsetDateTime,
    by: Option<&str>,
) -> UpdateStatement {
    Query::update()
        .table(ContentTable::Table)
        .value(ContentTable::Status, status.as_str().to_owned())
        .value(ContentTable::UpdatedBy, by.map(str::to_owned))
        .value(ContentTable::UpdatedAt, at)
        .and_where(Expr::col(ContentTable::Id).eq(id))
        .and_where(pg_support::scope_condition(ContentTable::TenantId, scope))
        .and_where(Expr::col(ContentTable::DeletedAt).is_null())
        .to_owned()
}

/// 给本作用域的一个存活对象置状态。
pub(super) fn update_object_status(
    scope: ContentScope,
    id: Uuid,
    status: ObjectStatus,
    at: OffsetDateTime,
    by: Option<&str>,
) -> UpdateStatement {
    Query::update()
        .table(ObjectTable::Table)
        .value(ObjectTable::Status, status.as_str().to_owned())
        .value(ObjectTable::UpdatedBy, by.map(str::to_owned))
        .value(ObjectTable::UpdatedAt, at)
        .and_where(Expr::col(ObjectTable::Id).eq(id))
        .and_where(pg_support::scope_condition(ObjectTable::TenantId, scope))
        .and_where(Expr::col(ObjectTable::DeletedAt).is_null())
        .to_owned()
}

/// upsert 一行内容元数据。**值来自参数,行来自 `parent`**(只写好 FROM / WHERE 的查询):父行查不到就一行都不写,
/// 所以「先验父行存活、再写」是同一条语句。时间戳写传入值:冲突时只更新 updated_at,created_at 保留已有行的
/// (和内存实现同一语义)。
pub(super) fn upsert_content_metadata(
    scope: ContentScope,
    metadata: ContentMetadata,
    mut parent: SelectStatement,
) -> InsertStatement {
    let values: [Expr; 11] = [
        metadata.content_id.into(),
        scope.tenant_id().into(),
        metadata.tags.into(),
        metadata.file_size.into(),
        metadata.file_name.into(),
        metadata.mime_type.into(),
        metadata.checksum.into(),
        metadata.checksum_algorithm.into(),
        metadata.metadata.into(),
        metadata.created_at.into(),
        metadata.updated_at.into(),
    ];
    parent.exprs(values);
    Query::insert()
        .into_table(ContentMetadataTable::Table)
        .columns([
            ContentMetadataTable::ContentId,
            ContentMetadataTable::TenantId,
            ContentMetadataTable::Tags,
            ContentMetadataTable::FileSize,
            ContentMetadataTable::FileName,
            ContentMetadataTable::MimeType,
            ContentMetadataTable::Checksum,
            ContentMetadataTable::ChecksumAlgorithm,
            ContentMetadataTable::Metadata,
            ContentMetadataTable::CreatedAt,
            ContentMetadataTable::UpdatedAt,
        ])
        .select_from(parent)
        .expect("列和值一一对应")
        .on_conflict(
            OnConflict::column(ContentMetadataTable::ContentId)
                .update_columns([
                    ContentMetadataTable::Tags,
                    ContentMetadataTable::FileSize,
                    ContentMetadataTable::FileName,
                    ContentMetadataTable::MimeType,
                    ContentMetadataTable::Checksum,
                    ContentMetadataTable::ChecksumAlgorithm,
                    ContentMetadataTable::Metadata,
                    ContentMetadataTable::UpdatedAt,
                ])
                .to_owned(),
        )
        .to_owned()
}

/// upsert 一行对象元数据:规则同 [`upsert_content_metadata`]。
pub(super) fn upsert_object_metadata(
    scope: ContentScope,
    metadata: ObjectMetadata,
    mut parent: SelectStatement,
) -> InsertStatement {
    let values: [Expr; 8] = [
        metadata.object_id.into(),
        scope.tenant_id().into(),
        metadata.size_bytes.into(),
        metadata.mime_type.into(),
        metadata.etag.into(),
        metadata.metadata.into(),
        metadata.created_at.into(),
        metadata.updated_at.into(),
    ];
    parent.exprs(values);
    Query::insert()
        .into_table(ObjectMetadataTable::Table)
        .columns([
            ObjectMetadataTable::ObjectId,
            ObjectMetadataTable::TenantId,
            ObjectMetadataTable::SizeBytes,
            ObjectMetadataTable::MimeType,
            ObjectMetadataTable::Etag,
            ObjectMetadataTable::Metadata,
            ObjectMetadataTable::CreatedAt,
            ObjectMetadataTable::UpdatedAt,
        ])
        .select_from(parent)
        .expect("列和值一一对应")
        .on_conflict(
            OnConflict::column(ObjectMetadataTable::ObjectId)
                .update_columns([
                    ObjectMetadataTable::SizeBytes,
                    ObjectMetadataTable::MimeType,
                    ObjectMetadataTable::Etag,
                    ObjectMetadataTable::Metadata,
                    ObjectMetadataTable::UpdatedAt,
                ])
                .to_owned(),
        )
        .to_owned()
}
