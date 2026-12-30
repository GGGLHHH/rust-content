//! 跨两个仓储的操作的**逐步写法**:依次调两个端口的单表方法。
//!
//! 它是参考实现,两处用它:
//! - [`ObjectRepo`] 里对应方法的默认实现(内存仓储、下游自己写的仓储都走这里);
//! - PG 的合并语句被库拒绝时退回这里重做,所以报什么错、留下哪些行都由它定。
//!
//! 合并语句成功时的结果也必须和它一样(`tests/content_repo_conformance.rs` 内存 / PG 对拍)。

use uuid::Uuid;

use super::content_repo::ContentRepo;
use super::object_repo::ObjectRepo;
use super::upload::{NewUpload, UploadRows, UploadSettlement};
use crate::content_error::ContentError;
use crate::content_scope::ContentScope;
use crate::content_status::ContentStatus;
use crate::object_status::ObjectStatus;
use crate::opened_content::OpenedContent;
use crate::types::ContentMetadata;

/// 见 [`ObjectRepo::open_content`]。
pub(super) async fn open_content<O: ObjectRepo + ?Sized>(
    contents: &dyn ContentRepo,
    objects: &O,
    scope: ContentScope,
    content_id: Uuid,
) -> Result<OpenedContent, ContentError> {
    let opened = open_content_without_metadata(contents, objects, scope, content_id).await?;
    Ok(opened.with_metadata(contents.get_metadata(scope, content_id).await))
}

/// 见 [`ObjectRepo::open_content_without_metadata`]。
pub(super) async fn open_content_without_metadata<O: ObjectRepo + ?Sized>(
    contents: &dyn ContentRepo,
    objects: &O,
    scope: ContentScope,
    content_id: Uuid,
) -> Result<OpenedContent, ContentError> {
    let content = contents.get(scope, content_id).await?;
    OpenedContent::try_new(content, objects.list_by_content(scope, content_id).await)
}

/// 见 [`ObjectRepo::create_upload`]。哪一步失败就停在哪一步,前面建好的行留下(没有补偿删除,有意接受)。
pub(super) async fn create_upload<O: ObjectRepo + ?Sized>(
    contents: &dyn ContentRepo,
    objects: &O,
    scope: ContentScope,
    upload: NewUpload,
    by: Option<&str>,
) -> Result<UploadRows, ContentError> {
    let content = contents.create(scope, upload.content.clone(), by).await?;
    let (new_object, metadata) = upload.into_children(scope, content.id);
    let object = objects.create(scope, new_object, by).await?;
    if let Some(metadata) = metadata {
        contents.set_metadata(scope, metadata).await?;
    }
    Ok(UploadRows { content, object })
}

/// 见 [`ObjectRepo::settle_upload`]。两次翻状态致命,中间写元数据**非致命**(失败仅忽略,只少那一份)。
pub(super) async fn settle_upload<O: ObjectRepo + ?Sized>(
    contents: &dyn ContentRepo,
    objects: &O,
    scope: ContentScope,
    settlement: UploadSettlement,
    by: Option<&str>,
) -> Result<UploadRows, ContentError> {
    let UploadSettlement {
        content_id,
        object_metadata,
        content_metadata,
        at,
    } = settlement;
    let object_id = object_metadata.object_id;
    let file_size = object_metadata.size_bytes;
    objects
        .set_status(scope, object_id, ObjectStatus::Uploaded, at, by)
        .await?;
    let _ = objects.set_metadata(scope, object_metadata).await;
    let content_metadata = match content_metadata {
        Some(metadata) => Ok(metadata),
        None => {
            let existing = contents.get_metadata(scope, content_id).await;
            existing.map(|metadata| ContentMetadata {
                file_size,
                updated_at: at,
                ..metadata
            })
        }
    };
    if let Ok(metadata) = content_metadata {
        let _ = contents.set_metadata(scope, metadata).await;
    }
    contents
        .set_status(scope, content_id, ContentStatus::Uploaded, at, by)
        .await?;
    // 回读最终态(状态已翻)。
    let content = contents.get(scope, content_id).await?;
    let object = objects.get(scope, object_id).await?;
    Ok(UploadRows { content, object })
}
