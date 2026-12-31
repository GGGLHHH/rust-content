//! 上传的仓储输入与结果:开账 [`NewUpload`]、销账 [`UploadSettlement`],以及两者都返回的 [`UploadRows`]。
//! 对应 [`ObjectRepo::create_upload`](crate::ObjectRepo::create_upload) 和
//! [`ObjectRepo::settle_upload`](crate::ObjectRepo::settle_upload)。

use serde_json::{Map, Value};
use time::OffsetDateTime;
use uuid::Uuid;

use super::content_repo::NewContent;
use super::object_repo::NewObject;
use crate::content_scope::ContentScope;
use crate::object_key;
use crate::types::{Content, ContentMetadata, Object, ObjectMetadata};

/// 上传开账:一条内容、它的占位对象,(两步上传)外加用户声明的内容元数据。各行的 id 由仓储生成,
/// 时间戳都取 `content.created_at`。
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct NewUpload {
    /// 内容行。
    pub content: NewContent,
    /// 对象行的存储后端名。
    pub storage_backend_name: String,
    /// 后端内的 key。`None` → 按作用域和新内容的 id 生成,见 [`Self::object_key_for`]。
    pub object_key: Option<String>,
    /// 对象行的原始文件名。
    pub file_name: Option<String>,
    /// 一起写下的内容元数据;`None` 不写(一步上传到销账时才写)。
    pub metadata: Option<NewContentMetadata>,
}

/// 开账时写下的内容元数据:上传方声明的那几项。大小、校验和这时还不知道,留空。
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct NewContentMetadata {
    /// 标签。
    pub tags: Vec<String>,
    /// 原始文件名。
    pub file_name: Option<String>,
    /// MIME 类型。
    pub mime_type: Option<String>,
    /// 自由表单 JSONB。
    pub metadata: Value,
}

impl NewUpload {
    /// 只填内容行和存储后端名:key 由仓储生成,没有文件名,不写元数据。
    #[must_use]
    pub fn new(content: NewContent, storage_backend_name: String) -> Self {
        Self {
            content,
            storage_backend_name,
            object_key: None,
            file_name: None,
            metadata: None,
        }
    }

    /// 对象行用的 key:显式给了就原样用;没给 → 租户 `tenants/{tenant_id}/{content_id}/{uuid}`、
    /// 个人 `personal/{owner_id}/{content_id}/{uuid}`(每次调用生成一个新的)。
    #[must_use]
    pub fn object_key_for(&self, scope: ContentScope, content_id: Uuid) -> String {
        self.object_key
            .clone()
            .unwrap_or_else(|| object_key::mint(scope, &self.content, content_id))
    }

    /// 挂在内容 `content_id` 下的行:对象,和(声明了的话)内容元数据。
    pub(super) fn into_children(
        self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> (NewObject, Option<ContentMetadata>) {
        let created_at = self.content.created_at;
        let object = NewObject {
            content_id,
            object_key: self.object_key_for(scope, content_id),
            storage_backend_name: self.storage_backend_name,
            storage_class: None,
            file_name: self.file_name,
            object_type: None,
            created_at,
        };
        let metadata = self.metadata.map(|declared| ContentMetadata {
            tags: declared.tags,
            file_name: declared.file_name,
            mime_type: declared.mime_type,
            metadata: declared.metadata,
            ..ContentMetadata::new(content_id, created_at)
        });
        (object, metadata)
    }
}

impl NewContentMetadata {
    /// 没有标签、文件名、类型,`metadata = {}`。
    #[must_use]
    pub fn new() -> Self {
        Self {
            tags: Vec::new(),
            file_name: None,
            mime_type: None,
            metadata: Value::Object(Map::new()),
        }
    }
}

impl Default for NewContentMetadata {
    fn default() -> Self {
        Self::new()
    }
}

/// 上传销账:字节已经落到存储后端,把对象、内容两行翻成 Uploaded,并记下元数据。
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct UploadSettlement {
    /// 哪条内容。
    pub content_id: Uuid,
    /// 存储里那份字节的元数据(整份 upsert)。其中的 `object_id` 就是要翻状态的对象。
    pub object_metadata: ObjectMetadata,
    /// 内容元数据:`Some` → 整份 upsert(一步上传,这时才第一次写);`None` → 已有那一行只把 `file_size` 换成
    /// `object_metadata.size_bytes`,标签、文件名、类型、自由表单都不动,没有那一行就不写(两步上传,开账时写过了)。
    /// 给了就应当是 `content_id` 这条内容的;对不上时按它自己的 `content_id` 验父行,看不见的内容写不进去。
    pub content_metadata: Option<ContentMetadata>,
    /// 销账时刻:两行(和被补了大小的内容元数据)的 `updated_at`。
    pub at: OffsetDateTime,
}

impl UploadSettlement {
    /// 内容元数据只补大小(`content_metadata = None`)的销账。
    #[must_use]
    pub fn new(content_id: Uuid, object_metadata: ObjectMetadata, at: OffsetDateTime) -> Self {
        Self {
            content_id,
            object_metadata,
            content_metadata: None,
            at,
        }
    }
}

/// 一次上传的两行(刚写完时的样子)。
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct UploadRows {
    /// 内容行。
    pub content: Content,
    /// 对象行。
    pub object: Object,
}

impl UploadRows {
    /// 组装(自己覆盖端口方法时用)。
    #[must_use]
    pub fn new(content: Content, object: Object) -> Self {
        Self { content, object }
    }
}
