//! content 业务:[`ContentService`] 持 content/object 仓储端口 + ObjectStore blob 端口 + 时钟,编排 CRUD 与上传/下载。
//! 范式同分层 service:依赖 trait 而非实现,在此做编排/审计下传。
//! **入参是领域结构(`input` 模块),已由 app 在 HTTP 边界校验完**;审计主体经 `by: Option<&str>` 传。
//!
//! **作用域**:每个公开方法第一个业务参数是 `scope: ContentScope`(租户 / 个人),原样下传仓储 ——
//! 按 ID 取单条时别的作用域的内容一律 `NotFound`。新对象 key 也按作用域生成(见 [`object_key::mint`])。
//!
//! **端口是类型参数而不是 `Arc<dyn …>`**(指南「Generics versus `dyn Trait`」):服务独占它的端口
//! (指南「Avoid `Rc` and `Arc`」)。下游要在运行时二选一实现时,用端口 trait 给 `Arc<T>` / `Box<T>`
//! 的转发实现,写成 `ContentService<Arc<dyn ContentRepo>, Arc<dyn ObjectRepo>, Arc<dyn ObjectStore>>`。
//! 四个类型参数(其中时钟有默认值)是端口个数决定的,不再合并。
//!
//! **时间戳由服务定**:每个写用例经注入的 [`Clock`] 取一次 now(一个用例里的多次写共用它),传给仓储
//! (`NewContent` / `NewObject` 的 `created_at`、`update` / `set_status` / `soft_delete` 的 `at`、元数据结构的时间戳);
//! 仓储按传入值落库。注入固定时钟,读回来的时间戳就是它。

use bytes::Bytes;
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::clock::{Clock, SystemClock};
use crate::content_error::ContentError;
use crate::content_scope::ContentScope;
use crate::content_status::ContentStatus;
use crate::input::{
    CreateContentInput, PrepareUploadInput, SetContentMetadataInput, UpdateContentInput,
    UploadContentInput,
};
use crate::object_key;
use crate::object_status::ObjectStatus;
use crate::object_store::{ObjectStore, UploadRequest};
use crate::opened_content::OpenedContent;
use crate::outcome::{PrepareOutcome, Preview, UploadOutcome};
use crate::repo::{ContentRepo, NewContent, NewObject, ObjectRepo};
use crate::types::{Content, ContentMetadata, Object, ObjectMetadata};

/// 默认后端名(配合库内 `InMemoryObjectStore`)。
const DEFAULT_BACKEND_NAME: &str = "memory";

/// 空的自由表单 JSONB(`{}`)。
fn empty_json_object() -> Value {
    Value::Object(Map::new())
}

/// 内容服务。
///
/// 类型参数:`C` 内容仓储、`O` 对象仓储、`S` 对象存储、`K` 时钟(clock;`C` 已被内容仓储占用,默认
/// [`SystemClock`])。端口都是独占持有的;`Clone` 在各端口都能 `Clone` 时可用 —— 端口填 `Arc<…>` 时
/// 克隆就很便宜,适合放进 app 的共享状态。
///
/// # Examples
///
/// ```
/// use bytes::Bytes;
/// use content::{
///     ContentScope, ContentService, InMemoryContentRepo, InMemoryObjectRepo, InMemoryObjectStore,
///     UploadContentInput,
/// };
/// use uuid::Uuid;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), content::ContentError> {
/// let service = ContentService::new(
///     InMemoryContentRepo::new(),
///     InMemoryObjectRepo::new(),
///     InMemoryObjectStore::new(), // 生产:换成自己的 minio / S3 实现
///     "memory",
/// );
/// let scope = ContentScope::try_new_tenant(Uuid::now_v7())?;
/// let mut input = UploadContentInput::new(Uuid::now_v7(), Bytes::from_static(b"hello"));
/// input.file_name = Some("hello.txt".to_owned());
/// let outcome = service.upload_content(scope, input, Some("alice")).await?;
/// let bytes = service.download_content(scope, outcome.content.id).await?;
/// assert_eq!(&bytes[..], b"hello");
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct ContentService<C, O, S, K = SystemClock> {
    contents: C,
    objects: O,
    store: S,
    backend_name: String,
    clock: K,
}

impl<C: ContentRepo, O: ObjectRepo, S: ObjectStore> ContentService<C, O, S> {
    /// **便捷构造**:给齐两个仓储 + 一个 ObjectStore + 写进对象行的后端名(系统时钟)。
    /// 想换时钟 → 用 [`ContentService::builder`]。
    #[must_use]
    pub fn new(contents: C, objects: O, store: S, backend_name: impl Into<String>) -> Self {
        Self::builder(contents, objects, store)
            .backend_name(backend_name)
            .build()
    }

    /// **builder**:三个端口必填,其余取默认(`SystemClock` / 后端名 `"memory"`),再按需覆盖。
    /// ObjectStore 没有安全的默认值,所以和仓储一样在这里给出。
    pub fn builder(contents: C, objects: O, store: S) -> ContentServiceBuilder<C, O, S> {
        ContentServiceBuilder {
            contents,
            objects,
            store,
            backend_name: DEFAULT_BACKEND_NAME.to_owned(),
            clock: SystemClock,
        }
    }
}

impl<C: ContentRepo, O: ObjectRepo, S: ObjectStore, K: Clock> ContentService<C, O, S, K> {
    /// 建内容(仅 content 行,status=Created)。`by` = 审计主体。
    ///
    /// # Errors
    ///
    /// 仓储错误原样上抛(nil 租户 → `InvalidInput`,库错误 → `Internal`)。
    pub async fn create_content(
        &self,
        scope: ContentScope,
        input: CreateContentInput,
        by: Option<&str>,
    ) -> Result<Content, ContentError> {
        let new_content = NewContent {
            owner_id: input.owner_id,
            owner_type: input.owner_type,
            name: input.name,
            description: input.description,
            document_type: input.document_type,
            derivation_type: input
                .derivation_type
                .or_else(|| Some("original".to_owned())),
            created_at: self.clock.now(),
        };
        self.contents.create(scope, new_content, by).await
    }

    /// 查内容。(owner 级鉴权仍归 app 授权层。)
    ///
    /// # Errors
    ///
    /// 不存在 / 已软删 / 别的作用域 → `NotFound`。
    pub async fn get_content(
        &self,
        scope: ContentScope,
        id: Uuid,
    ) -> Result<Content, ContentError> {
        self.contents.get(scope, id).await
    }

    /// **全量更新**内容可编辑字段(PUT)。
    ///
    /// # Errors
    ///
    /// 不存在 / 已软删 / 别的作用域 → `NotFound`。
    pub async fn update_content(
        &self,
        scope: ContentScope,
        id: Uuid,
        input: UpdateContentInput,
        by: Option<&str>,
    ) -> Result<Content, ContentError> {
        // 不先查一遍:仓储的 `update` 只认 id 和四个可编辑字段(端口契约),看不见的行由它自己报 `NotFound`。
        // 所以这里的所有者只是占位,落不了库。
        let now = self.clock.now();
        let fields = NewContent {
            owner_id: Uuid::nil(),
            owner_type: input.owner_type,
            name: input.name,
            description: input.description,
            document_type: input.document_type,
            derivation_type: None,
            created_at: now,
        };
        self.contents
            .update(scope, &Content::new(id, scope, fields), now, by)
            .await
    }

    /// 软删内容。对象的清理是 DEFER(暂不级联软删 object/字节)。
    ///
    /// # Errors
    ///
    /// 已删 / 不存在 / 别的作用域 → `NotFound`。
    pub async fn delete_content(
        &self,
        scope: ContentScope,
        id: Uuid,
        by: Option<&str>,
    ) -> Result<(), ContentError> {
        self.contents
            .soft_delete(scope, id, self.clock.now(), by)
            .await
    }

    /// 列本作用域里某 owner 的存活内容(按 id desc)。个人作用域同样按 owner 过滤(只回自己的)。
    /// 返回 `Vec`:仓储从数据库取回的就是 `Vec`,原样交出(指南「Iterators vs. owned collections」的例外)。
    ///
    /// # Errors
    ///
    /// 仓储错误原样上抛。
    pub async fn list_content(
        &self,
        scope: ContentScope,
        owner_id: Uuid,
    ) -> Result<Vec<Content>, ContentError> {
        self.contents.list(scope, owner_id).await
    }

    /// 一次性上传(Go `UploadContent` 流):建 content + object 行 → 推字节 → 翻状态 → 同步元数据。
    ///
    /// **顺序与容错(对齐 Go 版)**:行先于字节;步骤 5–7(取后端元数据 / 写 object_metadata /
    /// 写 content_metadata)**非致命**(失败仅忽略,对象已是 Uploaded);步骤 4(object→Uploaded)与
    /// 步骤 8(content→Uploaded)致命。
    ///
    /// **一致性告知(有意接受,无跨 repo 事务,见 repo 模块文档)**:content 行与 object 行先于存储写建立;
    /// 若步骤 3 的 `ObjectStore::upload` 在行已存在后失败,则留下**孤儿行**(无补偿删除);若步骤 3 成功而
    /// 4/8 失败,则字节滞留。原子单元是单个 trait 方法,不在此跨两个仓储包一个 tx。
    ///
    /// # Errors
    ///
    /// 显式给的 `object_key` 不在本作用域前缀下 → `InvalidInput`(不建行);
    /// key 撞存活对象 → `Conflict`;存储失败 → `Storage`;其余仓储错误原样上抛。
    pub async fn upload_content(
        &self,
        scope: ContentScope,
        input: UploadContentInput,
        by: Option<&str>,
    ) -> Result<UploadOutcome, ContentError> {
        // 步骤 0:显式给的 object_key 必须在本作用域前缀下(建行之前校验,拒了不留孤儿行)。
        if let Some(key) = &input.object_key {
            object_key::check(scope, input.owner_id, key)?;
        }
        // 本用例的所有写共用一个 now(行、状态、元数据的时间戳一致)。
        let now = self.clock.now();
        // 步骤 1:建 content 行(status=Created)。
        let new_content = NewContent {
            owner_id: input.owner_id,
            owner_type: input.owner_type,
            name: input.name,
            description: input.description,
            document_type: input.document_type,
            derivation_type: Some("original".to_owned()),
            created_at: now,
        };
        let content = self.contents.create(scope, new_content, by).await?;

        // 步骤 2:定 object_key(None → 按作用域生成,见 object_key::mint)+ 建 object 行(默认后端、version=1、Created)。
        let object_key = match input.object_key {
            Some(key) => key,
            None => object_key::mint(scope, &content),
        };
        let new_object = NewObject {
            content_id: content.id,
            storage_backend_name: self.backend_name.clone(),
            storage_class: None,
            object_key: object_key.clone(),
            file_name: input.file_name.clone(),
            object_type: None,
            created_at: now,
        };
        let object = self.objects.create(scope, new_object, by).await?;

        // 步骤 3:推字节到后端。【孤儿行注意】行已建,此步失败则留孤儿(无补偿删除,有意接受)。
        let byte_len = input.data.len() as i64;
        let request = UploadRequest {
            object_key: object_key.clone(),
            mime_type: input.mime_type.clone(),
            file_name: input.file_name.clone(),
        };
        self.store.upload(request, input.data).await?;

        // 步骤 4(致命):object → Uploaded。
        self.objects
            .set_status(scope, object.id, ObjectStatus::Uploaded, now, by)
            .await?;

        // 步骤 5(非致命):读后端元数据(size/etag/content-type)。
        let stored = self.store.metadata(&object_key).await.ok();
        let size = stored.as_ref().map_or(byte_len, |stored| stored.size);
        let mime_type = stored
            .as_ref()
            .and_then(|stored| stored.content_type.clone())
            .or(input.mime_type);

        // 步骤 6(非致命):写 object_metadata(失败仅忽略)。
        let object_metadata = ObjectMetadata {
            object_id: object.id,
            size_bytes: Some(size),
            mime_type: mime_type.clone(),
            etag: stored.and_then(|stored| stored.etag),
            metadata: empty_json_object(),
            created_at: now,
            updated_at: now,
        };
        let _ = self.objects.set_metadata(scope, object_metadata).await;

        // 步骤 7(非致命):写 content_metadata(失败仅忽略)。
        let content_metadata = ContentMetadata {
            content_id: content.id,
            tags: input.tags,
            file_size: Some(size),
            file_name: input.file_name,
            mime_type,
            checksum: None,
            checksum_algorithm: None,
            metadata: input.custom_metadata.unwrap_or_else(empty_json_object),
            created_at: now,
            updated_at: now,
        };
        let _ = self.contents.set_metadata(scope, content_metadata).await;

        // 步骤 8(致命):content → Uploaded(原始内容终态)。
        self.contents
            .set_status(scope, content.id, ContentStatus::Uploaded, now, by)
            .await?;

        // 回读最终态实体(status 已翻 Uploaded),组装结果。
        let content = self.contents.get(scope, content.id).await?;
        let object = self.objects.get(scope, object.id).await?;
        Ok(UploadOutcome { content, object })
    }

    /// 两步上传①:建 content 行 + object 行(皆 Created)+ **用户声明的元数据先写** +
    /// 签直传凭证。字节由调用方拿凭证 PUT 后端,传完调 [`Self::confirm_upload`] 销账。
    /// 一致性告知(同一步上传):行先于字节;拿了凭证不传 → 留 Created 孤儿行(清理 DEFER)。
    ///
    /// # Errors
    ///
    /// 同 [`Self::upload_content`];签凭证真失败 → `Storage`(后端不支持不是错误,`upload_url = None`)。
    pub async fn prepare_upload(
        &self,
        scope: ContentScope,
        input: PrepareUploadInput,
        by: Option<&str>,
    ) -> Result<PrepareOutcome, ContentError> {
        // 0) 显式给的 object_key 必须在本作用域前缀下(同一步上传步骤 0)。
        if let Some(key) = &input.object_key {
            object_key::check(scope, input.owner_id, key)?;
        }
        let now = self.clock.now();
        // 1) content 行(同一步上传步骤 1)。
        let new_content = NewContent {
            owner_id: input.owner_id,
            owner_type: input.owner_type,
            name: input.name,
            description: input.description,
            document_type: input.document_type,
            derivation_type: Some("original".to_owned()),
            created_at: now,
        };
        let content = self.contents.create(scope, new_content, by).await?;
        // 2) object 行(同步骤 2)。
        let object_key = match input.object_key {
            Some(key) => key,
            None => object_key::mint(scope, &content),
        };
        let new_object = NewObject {
            content_id: content.id,
            storage_backend_name: self.backend_name.clone(),
            storage_class: None,
            object_key: object_key.clone(),
            file_name: input.file_name.clone(),
            object_type: None,
            created_at: now,
        };
        let object = self.objects.create(scope, new_object, by).await?;
        // 3) 用户声明的元数据 prepare 时即写(不等销账就可查);size/etag 留给 confirm 从后端补。
        let content_metadata = ContentMetadata {
            content_id: content.id,
            tags: input.tags,
            file_size: None,
            file_name: input.file_name,
            mime_type: input.mime_type.clone(),
            checksum: None,
            checksum_algorithm: None,
            metadata: input.custom_metadata.unwrap_or_else(empty_json_object),
            created_at: now,
            updated_at: now,
        };
        self.contents.set_metadata(scope, content_metadata).await?;
        // 4) 签凭证(None 透传 = 回退一步上传的信号)。
        let upload_url = self
            .store
            .upload_url(&object_key, input.mime_type.as_deref())
            .await?;
        Ok(PrepareOutcome {
            content,
            object,
            upload_url,
        })
    }

    /// 两步上传③(**不可省**,与 Go 原版 Optional 的刻意差异):本库读闸严格
    /// (Created 状态 preview/download → NotReady),不销账 = 传上去的字节永远读不出。
    /// **幂等**:已过账(Uploaded / Processed / Archived)再调直接返回(客户端网络重试安全)。
    ///
    /// # Errors
    ///
    /// 内容不存在 / 没有可销账的对象 → `NotFound`;字节还没传到后端 → `NotReady`。
    pub async fn confirm_upload(
        &self,
        scope: ContentScope,
        content_id: Uuid,
        by: Option<&str>,
    ) -> Result<Content, ContentError> {
        let opened = self
            .open_content_without_metadata(scope, content_id)
            .await?;
        self.confirm_opened(scope, opened, by).await
    }

    /// 同 [`Self::confirm_upload`],内容已经用 [`Self::open_content_without_metadata`] 或 [`Self::open_content`]
    /// (同一个 `scope`)取好。
    ///
    /// # Errors
    ///
    /// 同 [`Self::confirm_upload`]。
    pub async fn confirm_opened(
        &self,
        scope: ContentScope,
        opened: OpenedContent,
        by: Option<&str>,
    ) -> Result<Content, ContentError> {
        // 幂等 early-return 覆盖**全部已过账状态**(= 可下载的集合):
        // 只查 Uploaded 会让迟到的 confirm 重试把 Processed/Archived 回卷成 Uploaded —— 状态机倒车。
        if opened.content.status.is_downloadable() {
            return Ok(opened.content);
        }
        let content_id = opened.content.id;
        // 找 prepare 占的格子。也接受 Uploaded:上次 confirm 在"object 已翻、content 未翻"
        // 之间崩掉,重试要能续走(整个方法幂等到崩溃恢复,不只幂等到成功重放)。
        let target = opened
            .into_objects()?
            .into_iter()
            .find(|object| {
                matches!(
                    object.status,
                    ObjectStatus::Created | ObjectStatus::Uploaded
                )
            })
            .ok_or(ContentError::NotFound)?;
        // 核对字节真的落桶了 —— 没传就来销账 → NotReady(app 映射 409)。
        let stored = self.store.metadata(&target.object_key).await.map_err(|_| {
            ContentError::NotReady("bytes not found in backend, upload first".to_owned())
        })?;
        // 翻账(镜像一步上传步骤 4-8:object 致命 → 元数据非致命 → content 致命),共用一个 now。
        let now = self.clock.now();
        self.objects
            .set_status(scope, target.id, ObjectStatus::Uploaded, now, by)
            .await?;
        let object_metadata = ObjectMetadata {
            object_id: target.id,
            size_bytes: Some(stored.size),
            mime_type: stored.content_type,
            etag: stored.etag,
            metadata: empty_json_object(),
            created_at: now,
            updated_at: now,
        };
        let _ = self.objects.set_metadata(scope, object_metadata).await;
        // content_metadata 只补 size(prepare 写的 tags/mime/file_name/自由 jsonb 保留)。
        if let Ok(mut metadata) = self.contents.get_metadata(scope, content_id).await {
            metadata.file_size = Some(stored.size);
            metadata.updated_at = now;
            let _ = self.contents.set_metadata(scope, metadata).await;
        }
        self.contents
            .set_status(scope, content_id, ContentStatus::Uploaded, now, by)
            .await?;
        self.contents.get(scope, content_id).await
    }

    /// **打开一条内容**:内容行、元数据、全部存活对象一次取齐(PG 上是一条 SQL),之后的判断和读字节都不用再查库。
    ///
    /// 只判看不看得见,不判状态 —— 调用方先看 `opened.content` 判归属,过了再把它交给 `*_opened` 方法:
    /// [`Self::download_opened`]、[`Self::preview_url_opened`]、[`Self::download_url_opened`]、[`Self::confirm_opened`]。
    /// 其中只有 `download_url_opened` 要用元数据;用不到的接口改用 [`Self::open_content_without_metadata`]。
    ///
    /// # Errors
    ///
    /// 不存在 / 已软删 / 别的作用域 → `NotFound`。
    pub async fn open_content(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<OpenedContent, ContentError> {
        self.objects
            .open_content(&self.contents, scope, content_id)
            .await
    }

    /// 同 [`Self::open_content`],但**不读元数据**:自由表单多大都不拖慢列对象、销账、取字节、签预览地址。
    /// 这样打开的内容再去取元数据([`OpenedContent::metadata`]、[`Self::download_url_opened`])会报 `Internal`。
    ///
    /// # Errors
    ///
    /// 同 [`Self::open_content`]。
    pub async fn open_content_without_metadata(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<OpenedContent, ContentError> {
        self.objects
            .open_content_without_metadata(&self.contents, scope, content_id)
            .await
    }

    /// 下载内容主对象的字节(Go `DownloadContent` 流)。
    ///
    /// # Errors
    ///
    /// 内容不存在 → `NotFound`;状态不允许下载 → `NotReady`;无已上传对象 → `NotFound`;
    /// 后端取不到 → `Storage`。
    pub async fn download_content(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<Bytes, ContentError> {
        let opened = self
            .open_content_without_metadata(scope, content_id)
            .await?;
        self.download_opened(&opened).await
    }

    /// 同 [`Self::download_content`],内容已经取好(带不带元数据都行)。
    ///
    /// # Errors
    ///
    /// 见 [`OpenedContent::primary_object`];后端取不到 → `Storage`。
    pub async fn download_opened(&self, opened: &OpenedContent) -> Result<Bytes, ContentError> {
        let target = opened.primary_object()?;
        self.store.download(&target.object_key).await
    }

    /// 预览内容(展示用):字节 + 元数据说明书。状态闸与对象选择**同 download**
    /// ("可展示"=="可下载",同一生命周期约束)。元数据缺失(未同步)容忍为 `None`。
    /// DEFER:派生编排落地后,这里优先取 variant="preview" 的派生对象(缩略图/poster),
    /// 签名不变、调用方零改动 —— 签名就是为那天设计的。
    ///
    /// # Errors
    ///
    /// 同 [`Self::download_content`]。
    pub async fn preview_content(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<Preview, ContentError> {
        let opened = self.open_content(scope, content_id).await?;
        let data = self.download_opened(&opened).await?;
        let metadata = opened.into_metadata()?;
        Ok(Preview { data, metadata })
    }

    /// 预签名预览 URL(inline)。`Ok(None)` = 后端不支持 → 调用方回退字节代理(`preview_content`)。
    ///
    /// # Errors
    ///
    /// 状态闸同 [`Self::download_content`];签名真失败 → `Storage`。
    pub async fn preview_url(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<Option<String>, ContentError> {
        let opened = self
            .open_content_without_metadata(scope, content_id)
            .await?;
        self.preview_url_opened(&opened).await
    }

    /// 同 [`Self::preview_url`],内容已经取好(带不带元数据都行)。`Ok(None)` → 回退 [`Self::download_opened`]。
    ///
    /// # Errors
    ///
    /// 见 [`OpenedContent::primary_object`];签名真失败 → `Storage`。
    pub async fn preview_url_opened(
        &self,
        opened: &OpenedContent,
    ) -> Result<Option<String>, ContentError> {
        let target = opened.primary_object()?;
        self.store.preview_url(&target.object_key).await
    }

    /// 预签名下载 URL(attachment)。`Ok(None)` 同上回退。
    /// filename **优先 content_metadata**(经 set_content_metadata 可编辑 —— 用户改名后签新名),
    /// 回退 object 行(建行时的原始名,之后不可变)。
    ///
    /// # Errors
    ///
    /// 同 [`Self::preview_url`]。
    pub async fn download_url(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<Option<String>, ContentError> {
        let opened = self.open_content(scope, content_id).await?;
        self.download_url_opened(&opened).await
    }

    /// 同 [`Self::download_url`],内容已经用 [`Self::open_content`] 取好。`Ok(None)` → 回退 [`Self::download_opened`]。
    ///
    /// # Errors
    ///
    /// 同 [`Self::preview_url_opened`];元数据没读出来(见 [`OpenedContent::metadata`])→ `Internal`。
    pub async fn download_url_opened(
        &self,
        opened: &OpenedContent,
    ) -> Result<Option<String>, ContentError> {
        let target = opened.primary_object()?;
        let file_name = opened
            .metadata()?
            .and_then(|metadata| metadata.file_name.as_deref())
            .or(target.file_name.as_deref());
        self.store.download_url(&target.object_key, file_name).await
    }

    /// 设置内容元数据(全量替换,upsert)。
    ///
    /// # Errors
    ///
    /// 内容不存在 / 别的作用域 → `NotFound`。
    pub async fn set_content_metadata(
        &self,
        scope: ContentScope,
        input: SetContentMetadataInput,
    ) -> Result<(), ContentError> {
        // 不先验存在:仓储的 `set_metadata` 自己验父行,看不见的内容由它报 `NotFound`。
        let now = self.clock.now();
        let metadata = ContentMetadata {
            content_id: input.content_id,
            tags: input.tags,
            file_size: input.file_size,
            file_name: input.file_name,
            mime_type: input.mime_type,
            checksum: input.checksum,
            checksum_algorithm: input.checksum_algorithm,
            metadata: input.metadata,
            created_at: now,
            updated_at: now,
        };
        self.contents.set_metadata(scope, metadata).await
    }

    /// 查内容元数据。
    ///
    /// # Errors
    ///
    /// 不存在 / 别的作用域 → `NotFound`。
    pub async fn get_content_metadata(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<ContentMetadata, ContentError> {
        self.contents.get_metadata(scope, content_id).await
    }

    /// 列某内容的存活对象(按建序)。返回 `Vec` 的理由同 [`Self::list_content`]。
    ///
    /// # Errors
    ///
    /// 仓储错误原样上抛(别的作用域的内容 → 空列表)。
    pub async fn get_objects(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<Vec<Object>, ContentError> {
        self.objects.list_by_content(scope, content_id).await
    }

    /// 显式置内容状态(异步工作流钩子)。状态已 typed(类型即合法),故为对仓储 set_status 的薄包装。
    ///
    /// # Errors
    ///
    /// 已软删 / 不存在 / 别的作用域 → `NotFound`。
    pub async fn set_content_status(
        &self,
        scope: ContentScope,
        id: Uuid,
        status: ContentStatus,
        by: Option<&str>,
    ) -> Result<(), ContentError> {
        self.contents
            .set_status(scope, id, status, self.clock.now(), by)
            .await
    }

    /// 显式置对象状态(异步工作流钩子)。同上,薄包装。
    ///
    /// # Errors
    ///
    /// 已软删 / 不存在 / 别的作用域 → `NotFound`。
    pub async fn set_object_status(
        &self,
        scope: ContentScope,
        id: Uuid,
        status: ObjectStatus,
        by: Option<&str>,
    ) -> Result<(), ContentError> {
        self.objects
            .set_status(scope, id, status, self.clock.now(), by)
            .await
    }
}

/// [`ContentService`] 的 builder —— 三个端口已给齐,只覆盖要改的默认值。见 [`ContentService::builder`]。
/// 默认:时钟 `SystemClock`、后端名 `"memory"`。
#[derive(Clone, Debug)]
#[must_use = "builder 不调 build() 什么也不会发生"]
pub struct ContentServiceBuilder<C, O, S, K = SystemClock> {
    contents: C,
    objects: O,
    store: S,
    backend_name: String,
    clock: K,
}

impl<C: ContentRepo, O: ObjectRepo, S: ObjectStore, K: Clock> ContentServiceBuilder<C, O, S, K> {
    /// 设存储后端名(写进 object.storage_backend_name;默认 `"memory"`)。
    pub fn backend_name(mut self, name: impl Into<String>) -> Self {
        self.backend_name = name.into();
        self
    }

    /// 替换时间端口(默认 `SystemClock`)。服务每次写都经它取 now 交给仓储,仓储按传入值落库:
    /// content / object 行和两张元数据表读回来的时间戳都来自这里注入的时钟(测试注入固定时钟即可断言绝对值)。
    pub fn clock<NewClock: Clock>(
        self,
        clock: NewClock,
    ) -> ContentServiceBuilder<C, O, S, NewClock> {
        ContentServiceBuilder {
            contents: self.contents,
            objects: self.objects,
            store: self.store,
            backend_name: self.backend_name,
            clock,
        }
    }

    /// 组装。
    #[must_use]
    pub fn build(self) -> ContentService<C, O, S, K> {
        ContentService {
            contents: self.contents,
            objects: self.objects,
            store: self.store,
            backend_name: self.backend_name,
            clock: self.clock,
        }
    }
}

// 单元测试在同目录的 `content_service_tests.rs`(占了原文件的大半)。用 `#[path]` 挂进来而不是建
// `content_service/` 目录:本文件保持叶子模块(非叶子模块只放声明和重新导出)。
#[cfg(test)]
#[path = "content_service_tests.rs"]
mod tests;
