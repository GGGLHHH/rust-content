//! 跨两个仓储的操作的**逐步写法**:依次调两个端口的单表方法。
//!
//! 它是参考实现:[`ObjectRepo`] 里对应方法的默认实现就是它(内存仓储、下游自己写的仓储都走这里),
//! PG 的合并语句得出的结果必须和它一样(`tests/content_repo_conformance.rs` 两边对拍)。

use uuid::Uuid;

use super::content_repo::ContentRepo;
use super::object_repo::ObjectRepo;
use crate::content_error::ContentError;
use crate::content_scope::ContentScope;
use crate::opened_content::OpenedContent;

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
