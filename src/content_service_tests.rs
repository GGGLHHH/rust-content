//! [`ContentService`] 的单元测试(内存仓储 + 内存对象存储)。`content_service.rs` 用 `#[path]` 把本文件挂成它的
//! `mod tests`(测试占了原文件的大半;这样 `content_service.rs` 仍是单文件的叶子模块)。

use std::collections::HashMap;
use std::mem;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use time::OffsetDateTime;
use time::macros::datetime;
use uuid::Uuid;

use super::ContentService;
use crate::clock::{Clock, SystemClock};
use crate::content_error::ContentError;
use crate::content_scope::{ContentScope, DEFAULT_TENANT_ID};
use crate::content_status::ContentStatus;
use crate::in_memory_object_store::InMemoryObjectStore;
use crate::input::{
    CreateContentInput, PrepareUploadInput, SetContentMetadataInput, UpdateContentInput,
    UploadContentInput,
};
use crate::object_status::ObjectStatus;
use crate::object_store::{ObjectStore, StoredObjectMetadata, UploadRequest};
use crate::opened_content::OpenedContent;
use crate::repo::{
    ContentRepo, InMemoryContentRepo, InMemoryObjectRepo, NewContent, NewObject, ObjectLocation,
    ObjectRepo,
};
use crate::types::{Content, ContentMetadata, Object, ObjectMetadata};

/// 单测默认作用域:默认租户。
const SCOPE: ContentScope = ContentScope::Tenant(DEFAULT_TENANT_ID);

type MemoryService = ContentService<InMemoryContentRepo, InMemoryObjectRepo, InMemoryObjectStore>;

/// 下游运行时选实现时的写法:四个端口都是 `Arc<dyn …>`。
type DynService =
    ContentService<Arc<dyn ContentRepo>, Arc<dyn ObjectRepo>, Arc<dyn ObjectStore>, Arc<dyn Clock>>;

/// 共享端口的服务:测试要绕过服务直驱仓储 / 存储造状态时用。
type SharedService =
    ContentService<Arc<InMemoryContentRepo>, Arc<InMemoryObjectRepo>, Arc<InMemoryObjectStore>>;

fn service() -> MemoryService {
    ContentService::new(
        InMemoryContentRepo::new(),
        InMemoryObjectRepo::new(),
        InMemoryObjectStore::new(),
        "memory",
    )
}

/// 服务 + 它的三个端口(各持一份 `Arc`)。
struct Shared {
    service: SharedService,
    contents: Arc<InMemoryContentRepo>,
    objects: Arc<InMemoryObjectRepo>,
    store: Arc<InMemoryObjectStore>,
}

fn shared() -> Shared {
    let contents = Arc::new(InMemoryContentRepo::new());
    let objects = Arc::new(InMemoryObjectRepo::new());
    let store = Arc::new(InMemoryObjectStore::new());
    let service = ContentService::new(
        Arc::clone(&contents),
        Arc::clone(&objects),
        Arc::clone(&store),
        "memory",
    );
    Shared {
        service,
        contents,
        objects,
        store,
    }
}

fn upload_input(data: &'static [u8]) -> UploadContentInput {
    let mut input = UploadContentInput::new(Uuid::now_v7(), Bytes::from_static(data));
    input.name = Some("doc".to_owned());
    input.file_name = Some("doc.txt".to_owned());
    input.mime_type = Some("text/plain".to_owned());
    input.tags = vec!["a".to_owned()];
    input
}

fn prepare_input() -> PrepareUploadInput {
    let mut input = PrepareUploadInput::new(Uuid::now_v7());
    input.name = Some("doc".to_owned());
    input.file_name = Some("doc.txt".to_owned());
    input.mime_type = Some("text/plain".to_owned());
    input.tags = vec!["a".to_owned()];
    input
}

/// 模拟客户端拿凭证直传:直接往存储写 `key` 的字节。
async fn put_bytes(store: &InMemoryObjectStore, key: &str, data: &'static [u8]) {
    store
        .upload(UploadRequest::new(key.to_owned()), Bytes::from_static(data))
        .await
        .unwrap();
}

/// 上传→下载往返:upload 后 content/object 皆 Uploaded,download 取回原字节;元数据已同步。
#[tokio::test]
async fn upload_then_download_round_trip() {
    let service = service();
    let out = service
        .upload_content(SCOPE, upload_input(b"hello content"), Some("sys"))
        .await
        .unwrap();
    assert_eq!(out.content.status, ContentStatus::Uploaded);
    assert_eq!(out.object.status, ObjectStatus::Uploaded);

    let bytes = service
        .download_content(SCOPE, out.content.id)
        .await
        .unwrap();
    assert_eq!(&bytes[..], b"hello content");

    let metadata = service
        .get_content_metadata(SCOPE, out.content.id)
        .await
        .unwrap();
    assert_eq!(metadata.file_size, Some(13), "size 由步骤 7 从后端同步");
    assert_eq!(metadata.tags, vec!["a".to_owned()], "tags 透传");
}

/// 新建(未上传)内容不可下载 → `NotReady`(状态守卫)。
#[tokio::test]
async fn download_before_upload_is_not_ready() {
    let service = service();
    let content = service
        .create_content(SCOPE, CreateContentInput::new(Uuid::now_v7()), None)
        .await
        .unwrap();
    assert_eq!(
        content.derivation_type.as_deref(),
        Some("original"),
        "没给 derivation_type 时服务默认 original"
    );
    assert!(matches!(
        service.download_content(SCOPE, content.id).await,
        Err(ContentError::NotReady(_))
    ));
}

/// preview = 字节 + 展示说明书:字节同 download,metadata 里 mime/file_name 可直接填 HTTP 头。
#[tokio::test]
async fn preview_returns_bytes_with_metadata() {
    let service = service();
    let out = service
        .upload_content(SCOPE, upload_input(b"img-bytes"), Some("sys"))
        .await
        .unwrap();
    let preview = service
        .preview_content(SCOPE, out.content.id)
        .await
        .unwrap();
    assert_eq!(&preview.data[..], b"img-bytes");
    let metadata = preview.metadata.expect("upload 已同步元数据");
    assert_eq!(metadata.mime_type.as_deref(), Some("text/plain"));
    assert_eq!(metadata.file_name.as_deref(), Some("doc.txt"));
}

/// 状态闸与 download 同一把:未上传(created)→ NotReady;不存在 → NotFound。
#[tokio::test]
async fn preview_guards_match_download() {
    let service = service();
    let content = service
        .create_content(SCOPE, CreateContentInput::new(Uuid::now_v7()), None)
        .await
        .unwrap();
    assert!(matches!(
        service.preview_content(SCOPE, content.id).await,
        Err(ContentError::NotReady(_))
    ));
    assert!(matches!(
        service.preview_content(SCOPE, Uuid::now_v7()).await,
        Err(ContentError::NotFound)
    ));
}

/// URL 方法:状态闸照常;memory 后端 → Ok(None)(回退代理的判别信号,非错误)。
#[tokio::test]
async fn presign_urls_none_on_memory_backend() {
    let service = service();
    let out = service
        .upload_content(SCOPE, upload_input(b"x"), None)
        .await
        .unwrap();
    assert!(
        service
            .preview_url(SCOPE, out.content.id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        service
            .download_url(SCOPE, out.content.id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        matches!(
            service.preview_url(SCOPE, Uuid::now_v7()).await,
            Err(ContentError::NotFound)
        ),
        "闸照常:不存在 → NotFound(不是 None)"
    );
}

/// 测试用 store:覆写 URL 方法(字节走内存实现)—— 钉住 Some 回传 + filename / mime 透传。
struct UrlStore(InMemoryObjectStore);

#[async_trait]
impl ObjectStore for UrlStore {
    async fn upload(&self, request: UploadRequest, data: Bytes) -> Result<(), ContentError> {
        self.0.upload(request, data).await
    }
    async fn download(&self, object_key: &str) -> Result<Bytes, ContentError> {
        self.0.download(object_key).await
    }
    async fn delete(&self, object_key: &str) -> Result<(), ContentError> {
        self.0.delete(object_key).await
    }
    async fn metadata(&self, object_key: &str) -> Result<StoredObjectMetadata, ContentError> {
        self.0.metadata(object_key).await
    }
    async fn upload_url(
        &self,
        object_key: &str,
        mime_type: Option<&str>,
    ) -> Result<Option<String>, ContentError> {
        Ok(Some(format!(
            "https://cdn.test/put/{object_key}?mime={}",
            mime_type.unwrap_or("-")
        )))
    }
    async fn download_url(
        &self,
        object_key: &str,
        download_filename: Option<&str>,
    ) -> Result<Option<String>, ContentError> {
        Ok(Some(format!(
            "https://cdn.test/{object_key}?dl={}",
            download_filename.unwrap_or("-")
        )))
    }
    async fn preview_url(&self, object_key: &str) -> Result<Option<String>, ContentError> {
        Ok(Some(format!("https://cdn.test/{object_key}?inline")))
    }
}

fn url_service() -> ContentService<InMemoryContentRepo, InMemoryObjectRepo, UrlStore> {
    ContentService::new(
        InMemoryContentRepo::new(),
        InMemoryObjectRepo::new(),
        UrlStore(InMemoryObjectStore::new()),
        "cdn",
    )
}

/// URL 后端支持 presign 时:Some 原样回传;download filename **优先可编辑的 content_metadata**
/// (用户改名后签新名),preview 无 filename 参与。
#[tokio::test]
async fn presign_urls_pass_through_and_prefer_metadata_filename() {
    let service = url_service();
    let out = service
        .upload_content(SCOPE, upload_input(b"x"), None)
        .await
        .unwrap();
    let url = service
        .download_url(SCOPE, out.content.id)
        .await
        .unwrap()
        .unwrap();
    assert!(url.contains("?dl=doc.txt"), "上传时的原始名先生效: {url}");

    let mut rename = SetContentMetadataInput::new(out.content.id);
    rename.file_name = Some("renamed.txt".to_owned());
    service.set_content_metadata(SCOPE, rename).await.unwrap();
    let url = service
        .download_url(SCOPE, out.content.id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        url.contains("?dl=renamed.txt"),
        "metadata 是可编辑源,优先于 object 行: {url}"
    );

    let url = service
        .preview_url(SCOPE, out.content.id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        url.ends_with("?inline"),
        "preview 是 inline、无 filename: {url}"
    );
}

/// metadata 未同步(直接驱动仓储造"已上传但无元数据")→ preview 容忍为 None,不报错。
#[tokio::test]
async fn preview_without_metadata_degrades_to_none() {
    let Shared {
        service,
        contents,
        objects,
        store,
    } = shared();
    // 手工铺状态:content 行 + object 行 + 字节,全程不写 content_metadata。
    let now = OffsetDateTime::now_utc();
    let content = contents
        .create(SCOPE, NewContent::new(Uuid::now_v7(), now), None)
        .await
        .unwrap();
    let location = ObjectLocation {
        storage_backend_name: "memory".to_owned(),
        object_key: "k1".to_owned(),
    };
    let object = objects
        .create(SCOPE, NewObject::new(content.id, location, now), None)
        .await
        .unwrap();
    put_bytes(&store, "k1", b"raw").await;
    objects
        .set_status(SCOPE, object.id, ObjectStatus::Uploaded, now, None)
        .await
        .unwrap();
    contents
        .set_status(SCOPE, content.id, ContentStatus::Uploaded, now, None)
        .await
        .unwrap();

    let preview = service.preview_content(SCOPE, content.id).await.unwrap();
    assert_eq!(&preview.data[..], b"raw");
    assert!(preview.metadata.is_none(), "未同步过元数据应容忍为 None");
}

/// prepare(memory):账建了、格占了、凭证 None(回退信号);用户声明的元数据不等销账就可查。
#[tokio::test]
async fn prepare_creates_rows_and_metadata_without_url_on_memory() {
    let service = service();
    let out = service
        .prepare_upload(SCOPE, prepare_input(), None)
        .await
        .unwrap();
    assert_eq!(out.content.status, ContentStatus::Created);
    assert_eq!(out.object.status, ObjectStatus::Created);
    assert!(out.upload_url.is_none(), "memory 后端签不出凭证");
    let metadata = service
        .get_content_metadata(SCOPE, out.content.id)
        .await
        .unwrap();
    assert_eq!(metadata.tags, vec!["a".to_owned()]);
    assert_eq!(metadata.mime_type.as_deref(), Some("text/plain"));
    assert!(metadata.file_size.is_none(), "size 留给 confirm 从后端补");
}

/// 后端支持时:凭证 Some 且 mime 已传给 store(签进凭证的前提)。
#[tokio::test]
async fn prepare_carries_upload_url_when_backend_supports() {
    let service = url_service();
    let out = service
        .prepare_upload(SCOPE, prepare_input(), None)
        .await
        .unwrap();
    let url = out.upload_url.expect("该后端支持 presign");
    assert!(url.contains(&out.object.object_key), "{url}");
    assert!(url.contains("mime=text/plain"), "mime 应传到 store: {url}");
}

/// 两步全流程:prepare → 模拟客户端 PUT(直写 store)→ confirm → 可下载,size 已补。
#[tokio::test]
async fn prepare_then_confirm_round_trip() {
    let Shared { service, store, .. } = shared();
    let out = service
        .prepare_upload(SCOPE, prepare_input(), None)
        .await
        .unwrap();
    put_bytes(&store, &out.object.object_key, b"two-step bytes").await;
    let content = service
        .confirm_upload(SCOPE, out.content.id, None)
        .await
        .unwrap();
    assert_eq!(content.status, ContentStatus::Uploaded);
    let metadata = service
        .get_content_metadata(SCOPE, content.id)
        .await
        .unwrap();
    assert_eq!(metadata.file_size, Some(14), "size 由 confirm 从后端补");
    assert_eq!(
        metadata.tags,
        vec!["a".to_owned()],
        "prepare 写的 tags 不丢"
    );
    let bytes = service.download_content(SCOPE, content.id).await.unwrap();
    assert_eq!(&bytes[..], b"two-step bytes");
}

/// 没传字节就销账 → NotReady(app 映射 409);状态不动。
#[tokio::test]
async fn confirm_before_put_is_not_ready() {
    let service = service();
    let out = service
        .prepare_upload(SCOPE, prepare_input(), None)
        .await
        .unwrap();
    assert!(matches!(
        service.confirm_upload(SCOPE, out.content.id, None).await,
        Err(ContentError::NotReady(_))
    ));
    assert_eq!(
        service
            .get_content(SCOPE, out.content.id)
            .await
            .unwrap()
            .status,
        ContentStatus::Created
    );
}

/// confirm 幂等:重试(网络抖动)不报错、状态不变。
#[tokio::test]
async fn confirm_is_idempotent() {
    let Shared { service, store, .. } = shared();
    let out = service
        .prepare_upload(SCOPE, prepare_input(), None)
        .await
        .unwrap();
    put_bytes(&store, &out.object.object_key, b"x").await;
    service
        .confirm_upload(SCOPE, out.content.id, None)
        .await
        .unwrap();
    let again = service
        .confirm_upload(SCOPE, out.content.id, None)
        .await
        .unwrap();
    assert_eq!(again.status, ContentStatus::Uploaded);
}

/// 崩溃恢复:上次 confirm 在"object 已翻、content 未翻"之间挂掉 → 重试要能续走。
/// (直驱 repo 制造该状态;删掉 confirm 里 `| ObjectStatus::Uploaded` 这条匹配,本测试必红。)
#[tokio::test]
async fn confirm_resumes_after_crash_between_flips() {
    let Shared {
        service,
        objects,
        store,
        ..
    } = shared();
    let out = service
        .prepare_upload(SCOPE, prepare_input(), None)
        .await
        .unwrap();
    put_bytes(&store, &out.object.object_key, b"x").await;
    // 模拟半程崩溃:object 翻完、content 停在 Created。
    objects
        .set_status(
            SCOPE,
            out.object.id,
            ObjectStatus::Uploaded,
            OffsetDateTime::now_utc(),
            None,
        )
        .await
        .unwrap();
    let content = service
        .confirm_upload(SCOPE, out.content.id, None)
        .await
        .unwrap();
    assert_eq!(content.status, ContentStatus::Uploaded, "重试应续走完账");
}

/// 迟到的 confirm 重试不回卷状态:Processed/Archived 原样返回(状态机不倒车)。
#[tokio::test]
async fn confirm_never_rewinds_processed_or_archived() {
    let Shared { service, store, .. } = shared();
    let out = service
        .prepare_upload(SCOPE, prepare_input(), None)
        .await
        .unwrap();
    put_bytes(&store, &out.object.object_key, b"x").await;
    service
        .confirm_upload(SCOPE, out.content.id, None)
        .await
        .unwrap();
    service
        .set_content_status(SCOPE, out.content.id, ContentStatus::Archived, None)
        .await
        .unwrap();
    let content = service
        .confirm_upload(SCOPE, out.content.id, None)
        .await
        .unwrap();
    assert_eq!(
        content.status,
        ContentStatus::Archived,
        "confirm 重试不得回卷已推进的状态"
    );
}

/// 没有可销账对象(格子从未占/已删)→ NotFound。
#[tokio::test]
async fn confirm_without_object_is_not_found() {
    let service = service();
    let content = service
        .create_content(SCOPE, CreateContentInput::new(Uuid::now_v7()), None)
        .await
        .unwrap();
    assert!(matches!(
        service.confirm_upload(SCOPE, content.id, None).await,
        Err(ContentError::NotFound)
    ));
}

/// 跨租户:A 上传的内容,B 作用域经 service 的每个按 ID 方法都 NotFound;A 的状态不受影响。
#[tokio::test]
async fn cross_tenant_service_calls_are_not_found() {
    let service = service();
    let a = ContentScope::try_new_tenant(Uuid::now_v7()).unwrap();
    let b = ContentScope::try_new_tenant(Uuid::now_v7()).unwrap();
    let out = service
        .upload_content(a, upload_input(b"a-bytes"), None)
        .await
        .unwrap();
    let id = out.content.id;
    let not_found =
        |result: Result<(), ContentError>| matches!(result, Err(ContentError::NotFound));
    assert!(not_found(service.get_content(b, id).await.map(drop)));
    assert!(not_found(service.download_content(b, id).await.map(drop)));
    assert!(not_found(service.preview_content(b, id).await.map(drop)));
    assert!(not_found(service.preview_url(b, id).await.map(drop)));
    assert!(not_found(service.download_url(b, id).await.map(drop)));
    assert!(not_found(
        service.get_content_metadata(b, id).await.map(drop)
    ));
    assert!(not_found(
        service.confirm_upload(b, id, None).await.map(drop)
    ));
    let hijack = UpdateContentInput {
        name: Some("hijack".into()),
        ..UpdateContentInput::default()
    };
    assert!(not_found(
        service.update_content(b, id, hijack, None).await.map(drop)
    ));
    assert!(not_found(
        service
            .set_content_metadata(b, SetContentMetadataInput::new(id))
            .await
    ));
    assert!(not_found(
        service
            .set_content_status(b, id, ContentStatus::Archived, None)
            .await
    ));
    assert!(not_found(
        service
            .set_object_status(b, out.object.id, ObjectStatus::Failed, None)
            .await
    ));
    assert!(not_found(service.delete_content(b, id, None).await));
    assert!(service.get_objects(b, id).await.unwrap().is_empty());
    assert!(
        service
            .list_content(b, out.content.owner_id)
            .await
            .unwrap()
            .is_empty()
    );
    // A 原样:还在、名字没被改、可下载
    let content = service.get_content(a, id).await.unwrap();
    assert_eq!(content.name.as_deref(), Some("doc"));
    assert_eq!(content.status, ContentStatus::Uploaded);
    assert_eq!(
        &service.download_content(a, id).await.unwrap()[..],
        b"a-bytes"
    );
}

/// 个人作用域:list 按 owner 过滤;租户作用域看不到个人内容;tenant_id = None。
#[tokio::test]
async fn personal_scope_lists_by_owner_and_hides_from_tenants() {
    let service = service();
    let personal = ContentScope::Personal;
    let mine = upload_input(b"me");
    let me = mine.owner_id;
    let out = service.upload_content(personal, mine, None).await.unwrap();
    service
        .upload_content(personal, upload_input(b"other"), None)
        .await
        .unwrap();
    assert_eq!(out.content.tenant_id, None);
    let listed = service.list_content(personal, me).await.unwrap();
    let listed_ids: Vec<Uuid> = listed.iter().map(|content| content.id).collect();
    assert_eq!(listed_ids, vec![out.content.id]);
    assert!(matches!(
        service.get_content(SCOPE, out.content.id).await,
        Err(ContentError::NotFound)
    ));
    assert!(service.list_content(SCOPE, me).await.unwrap().is_empty());
}

/// nil 租户:构造即拒;直接写 `Tenant(nil)` 调 service → 仓储入口拒(InvalidInput)。
#[tokio::test]
async fn nil_tenant_scope_is_invalid_input() {
    assert!(matches!(
        ContentScope::try_new_tenant(Uuid::nil()),
        Err(ContentError::InvalidInput(_))
    ));
    let service = service();
    assert!(matches!(
        service
            .upload_content(ContentScope::Tenant(Uuid::nil()), upload_input(b"x"), None)
            .await,
        Err(ContentError::InvalidInput(_))
    ));
}

/// 下游在运行时二选一实现:端口填 `Arc<dyn …>`(经端口 trait 的转发实现)照常工作,
/// 存储的 presign 方法也转发到具体后端(不会退回默认的 None)。
#[tokio::test]
async fn service_over_arc_dyn_ports_works() {
    let contents: Arc<dyn ContentRepo> = Arc::new(InMemoryContentRepo::new());
    let objects: Arc<dyn ObjectRepo> = Arc::new(InMemoryObjectRepo::new());
    let store: Arc<dyn ObjectStore> = Arc::new(UrlStore(InMemoryObjectStore::new()));
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let service: DynService = ContentService::builder(contents, objects, store)
        .backend_name("cdn")
        .clock(clock)
        .build();
    let cloned = service.clone();
    let out = cloned
        .upload_content(SCOPE, upload_input(b"dyn"), None)
        .await
        .unwrap();
    assert_eq!(out.object.storage_backend_name, "cdn");
    assert_eq!(
        &service
            .download_content(SCOPE, out.content.id)
            .await
            .unwrap()[..],
        b"dyn"
    );
    let url = service.preview_url(SCOPE, out.content.id).await.unwrap();
    assert!(
        url.is_some_and(|url| url.ends_with("?inline")),
        "Arc<dyn ObjectStore> 必须把 preview_url 转发给具体后端"
    );
}

/// 独占所有权的运行时选择:端口填 `Box<dyn …>`。
#[tokio::test]
async fn service_over_box_dyn_ports_works() {
    let service: ContentService<Box<dyn ContentRepo>, Box<dyn ObjectRepo>, Box<dyn ObjectStore>> =
        ContentService::new(
            Box::new(InMemoryContentRepo::new()),
            Box::new(InMemoryObjectRepo::new()),
            Box::new(InMemoryObjectStore::new()),
            "memory",
        );
    let out = service
        .upload_content(SCOPE, upload_input(b"box"), None)
        .await
        .unwrap();
    assert_eq!(
        &service
            .download_content(SCOPE, out.content.id)
            .await
            .unwrap()[..],
        b"box"
    );
}

/// 数调用次数的时钟:证明 builder 注入的时钟真的被服务用上。
#[derive(Default)]
struct CountingClock(AtomicUsize);

impl Clock for CountingClock {
    fn now(&self) -> OffsetDateTime {
        self.0.fetch_add(1, Ordering::SeqCst);
        OffsetDateTime::UNIX_EPOCH
    }
}

#[tokio::test]
async fn builder_clock_is_used_by_service() {
    let clock = Arc::new(CountingClock::default());
    let service = ContentService::builder(
        InMemoryContentRepo::new(),
        InMemoryObjectRepo::new(),
        InMemoryObjectStore::new(),
    )
    .clock(Arc::clone(&clock))
    .build();
    service
        .upload_content(SCOPE, upload_input(b"t"), None)
        .await
        .unwrap();
    assert!(
        clock.0.load(Ordering::SeqCst) > 0,
        "upload_content 应经注入的时钟取 now"
    );
}

/// 手动拨的时钟:测试里按步骤换时刻,证明每一步落库的时间戳都来自注入的时钟。
struct ManualClock(Mutex<OffsetDateTime>);

impl ManualClock {
    fn new(at: OffsetDateTime) -> Self {
        Self(Mutex::new(at))
    }

    fn set(&self, at: OffsetDateTime) {
        *self.0.lock().expect("ManualClock 的锁不应中毒") = at;
    }
}

impl Clock for ManualClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().expect("ManualClock 的锁不应中毒")
    }
}

/// 服务 + 共享的内存端口 + 手动时钟(测试要绕过服务读仓储里的原始行)。
struct Clocked {
    service: ContentService<
        Arc<InMemoryContentRepo>,
        Arc<InMemoryObjectRepo>,
        Arc<InMemoryObjectStore>,
        Arc<ManualClock>,
    >,
    contents: Arc<InMemoryContentRepo>,
    objects: Arc<InMemoryObjectRepo>,
    store: Arc<InMemoryObjectStore>,
    clock: Arc<ManualClock>,
}

fn clocked(start: OffsetDateTime) -> Clocked {
    let contents = Arc::new(InMemoryContentRepo::new());
    let objects = Arc::new(InMemoryObjectRepo::new());
    let store = Arc::new(InMemoryObjectStore::new());
    let clock = Arc::new(ManualClock::new(start));
    let service = ContentService::builder(
        Arc::clone(&contents),
        Arc::clone(&objects),
        Arc::clone(&store),
    )
    .clock(Arc::clone(&clock))
    .build();
    Clocked {
        service,
        contents,
        objects,
        store,
        clock,
    }
}

const T1: OffsetDateTime = datetime!(2030-01-02 03:04:05.123456 UTC);
const T2: OffsetDateTime = datetime!(2030-01-03 03:04:05.5 UTC);
const T3: OffsetDateTime = datetime!(2030-01-04 00:00 UTC);
const T4: OffsetDateTime = datetime!(2030-01-05 00:00 UTC);
const T5: OffsetDateTime = datetime!(2030-01-06 00:00 UTC);

/// 一次性上传 → 改 → 改元数据 → 置状态 → 软删:每一步读回的时间戳都等于那一刻注入的时钟值;
/// created_at 只在建行 / 首次写元数据时定下,之后不变。
#[tokio::test]
async fn upload_flow_timestamps_come_from_injected_clock() {
    let Clocked {
        service,
        contents,
        objects,
        clock,
        ..
    } = clocked(T1);
    let out = service
        .upload_content(SCOPE, upload_input(b"clock"), Some("sys"))
        .await
        .unwrap();
    let (content_id, object_id) = (out.content.id, out.object.id);
    assert_eq!(
        (out.content.created_at, out.content.updated_at),
        (T1, T1),
        "上传:content 行的时间戳 = 时钟"
    );
    assert_eq!(
        (out.object.created_at, out.object.updated_at),
        (T1, T1),
        "上传:object 行的时间戳 = 时钟"
    );
    let metadata = service
        .get_content_metadata(SCOPE, content_id)
        .await
        .unwrap();
    assert_eq!((metadata.created_at, metadata.updated_at), (T1, T1));
    let object_metadata = objects.get_metadata(SCOPE, object_id).await.unwrap();
    assert_eq!(
        (object_metadata.created_at, object_metadata.updated_at),
        (T1, T1)
    );

    clock.set(T2);
    let rename = UpdateContentInput {
        name: Some("renamed".to_owned()),
        ..UpdateContentInput::default()
    };
    let updated = service
        .update_content(SCOPE, content_id, rename, None)
        .await
        .unwrap();
    assert_eq!((updated.created_at, updated.updated_at), (T1, T2), "改");

    clock.set(T3);
    let mut tags = SetContentMetadataInput::new(content_id);
    tags.tags = vec!["t".to_owned()];
    service.set_content_metadata(SCOPE, tags).await.unwrap();
    let metadata = service
        .get_content_metadata(SCOPE, content_id)
        .await
        .unwrap();
    assert_eq!(
        (metadata.created_at, metadata.updated_at),
        (T1, T3),
        "改元数据:保留首次的 created_at"
    );

    clock.set(T4);
    service
        .set_content_status(SCOPE, content_id, ContentStatus::Processed, None)
        .await
        .unwrap();
    service
        .set_object_status(SCOPE, object_id, ObjectStatus::Failed, None)
        .await
        .unwrap();
    let content = service.get_content(SCOPE, content_id).await.unwrap();
    assert_eq!((content.created_at, content.updated_at), (T1, T4), "置状态");
    let object = objects.get(SCOPE, object_id).await.unwrap();
    assert_eq!(
        (object.created_at, object.updated_at),
        (T1, T4),
        "置对象状态"
    );

    clock.set(T5);
    service
        .delete_content(SCOPE, content_id, None)
        .await
        .unwrap();
    let (deleted, deleted_at) = contents.raw_row(content_id).expect("软删只打标记,行还在");
    assert_eq!(deleted_at, Some(T5), "软删:deleted_at = 时钟");
    assert_eq!((deleted.created_at, deleted.updated_at), (T1, T5));
}

/// 两步上传:prepare 时刻建行 + 写元数据,confirm 时刻翻状态 + 补元数据。
#[tokio::test]
async fn prepare_confirm_timestamps_come_from_injected_clock() {
    let Clocked {
        service,
        objects,
        store,
        clock,
        ..
    } = clocked(T1);
    let out = service
        .prepare_upload(SCOPE, prepare_input(), None)
        .await
        .unwrap();
    assert_eq!((out.content.created_at, out.content.updated_at), (T1, T1));
    assert_eq!((out.object.created_at, out.object.updated_at), (T1, T1));
    put_bytes(&store, &out.object.object_key, b"two-step").await;

    clock.set(T2);
    let content = service
        .confirm_upload(SCOPE, out.content.id, None)
        .await
        .unwrap();
    assert_eq!((content.created_at, content.updated_at), (T1, T2));
    let object = objects.get(SCOPE, out.object.id).await.unwrap();
    assert_eq!((object.created_at, object.updated_at), (T1, T2));
    let metadata = service
        .get_content_metadata(SCOPE, out.content.id)
        .await
        .unwrap();
    assert_eq!(
        (metadata.created_at, metadata.updated_at),
        (T1, T2),
        "prepare 写、confirm 补:created_at 是 prepare 的"
    );
    let object_metadata = objects.get_metadata(SCOPE, out.object.id).await.unwrap();
    assert_eq!(
        (object_metadata.created_at, object_metadata.updated_at),
        (T2, T2),
        "object_metadata 在 confirm 时才第一次写"
    );
}

/// 软删对象:`deleted_at` 和 `updated_at` 都是传入的 `at`(仓储直驱;服务目前不单独删对象)。
#[tokio::test]
async fn object_soft_delete_uses_given_time() {
    let Clocked { objects, .. } = clocked(T1);
    let location = ObjectLocation {
        storage_backend_name: "memory".to_owned(),
        object_key: "k".to_owned(),
    };
    let object = objects
        .create(SCOPE, NewObject::new(Uuid::now_v7(), location, T1), None)
        .await
        .unwrap();
    objects
        .soft_delete(SCOPE, object.id, T2, None)
        .await
        .unwrap();
    let (deleted, deleted_at) = objects.raw_row(object.id).expect("软删只打标记,行还在");
    assert_eq!(deleted_at, Some(T2));
    assert_eq!((deleted.created_at, deleted.updated_at), (T1, T2));
}

/// 记下被调了哪些方法的仓储:钉住「一个用例调几次仓储」。PG 上每次调用就是一个事务,
/// 谁在服务里多加一次查询,下面的用例就会红。
struct Recorded<R> {
    inner: R,
    calls: Arc<Mutex<Vec<&'static str>>>,
}

impl<R> Recorded<R> {
    fn record(&self, call: &'static str) {
        self.calls.lock().expect("调用记录的锁不应中毒").push(call);
    }
}

#[async_trait]
impl<R: ContentRepo> ContentRepo for Recorded<R> {
    async fn create(
        &self,
        scope: ContentScope,
        content: NewContent,
        by: Option<&str>,
    ) -> Result<Content, ContentError> {
        self.record("contents.create");
        self.inner.create(scope, content, by).await
    }
    async fn get(&self, scope: ContentScope, id: Uuid) -> Result<Content, ContentError> {
        self.record("contents.get");
        self.inner.get(scope, id).await
    }
    async fn get_many(
        &self,
        scope: ContentScope,
        ids: &[Uuid],
    ) -> Result<Vec<Content>, ContentError> {
        self.record("contents.get_many");
        self.inner.get_many(scope, ids).await
    }
    async fn update(
        &self,
        scope: ContentScope,
        content: &Content,
        at: OffsetDateTime,
        by: Option<&str>,
    ) -> Result<Content, ContentError> {
        self.record("contents.update");
        self.inner.update(scope, content, at, by).await
    }
    async fn set_status(
        &self,
        scope: ContentScope,
        id: Uuid,
        status: ContentStatus,
        at: OffsetDateTime,
        by: Option<&str>,
    ) -> Result<(), ContentError> {
        self.record("contents.set_status");
        self.inner.set_status(scope, id, status, at, by).await
    }
    async fn soft_delete(
        &self,
        scope: ContentScope,
        id: Uuid,
        at: OffsetDateTime,
        by: Option<&str>,
    ) -> Result<(), ContentError> {
        self.record("contents.soft_delete");
        self.inner.soft_delete(scope, id, at, by).await
    }
    async fn list(
        &self,
        scope: ContentScope,
        owner_id: Uuid,
    ) -> Result<Vec<Content>, ContentError> {
        self.record("contents.list");
        self.inner.list(scope, owner_id).await
    }
    async fn set_metadata(
        &self,
        scope: ContentScope,
        metadata: ContentMetadata,
    ) -> Result<(), ContentError> {
        self.record("contents.set_metadata");
        self.inner.set_metadata(scope, metadata).await
    }
    async fn get_metadata(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<ContentMetadata, ContentError> {
        self.record("contents.get_metadata");
        self.inner.get_metadata(scope, content_id).await
    }
    async fn get_metadata_many(
        &self,
        scope: ContentScope,
        ids: &[Uuid],
    ) -> Result<HashMap<Uuid, ContentMetadata>, ContentError> {
        self.record("contents.get_metadata_many");
        self.inner.get_metadata_many(scope, ids).await
    }
}

/// 合并方法只记一笔,里面怎么拼交给 `inner`(它自己调自己,不再经过记录器);对内容仓储的调用照记。
#[async_trait]
impl<R: ObjectRepo> ObjectRepo for Recorded<R> {
    async fn create(
        &self,
        scope: ContentScope,
        object: NewObject,
        by: Option<&str>,
    ) -> Result<Object, ContentError> {
        self.record("objects.create");
        self.inner.create(scope, object, by).await
    }
    async fn get(&self, scope: ContentScope, id: Uuid) -> Result<Object, ContentError> {
        self.record("objects.get");
        self.inner.get(scope, id).await
    }
    async fn list_by_content(
        &self,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<Vec<Object>, ContentError> {
        self.record("objects.list_by_content");
        self.inner.list_by_content(scope, content_id).await
    }
    async fn get_by_location(
        &self,
        scope: ContentScope,
        location: &ObjectLocation,
    ) -> Result<Object, ContentError> {
        self.record("objects.get_by_location");
        self.inner.get_by_location(scope, location).await
    }
    async fn set_status(
        &self,
        scope: ContentScope,
        id: Uuid,
        status: ObjectStatus,
        at: OffsetDateTime,
        by: Option<&str>,
    ) -> Result<(), ContentError> {
        self.record("objects.set_status");
        self.inner.set_status(scope, id, status, at, by).await
    }
    async fn soft_delete(
        &self,
        scope: ContentScope,
        id: Uuid,
        at: OffsetDateTime,
        by: Option<&str>,
    ) -> Result<(), ContentError> {
        self.record("objects.soft_delete");
        self.inner.soft_delete(scope, id, at, by).await
    }
    async fn set_metadata(
        &self,
        scope: ContentScope,
        metadata: ObjectMetadata,
    ) -> Result<(), ContentError> {
        self.record("objects.set_metadata");
        self.inner.set_metadata(scope, metadata).await
    }
    async fn get_metadata(
        &self,
        scope: ContentScope,
        object_id: Uuid,
    ) -> Result<ObjectMetadata, ContentError> {
        self.record("objects.get_metadata");
        self.inner.get_metadata(scope, object_id).await
    }
    async fn open_content(
        &self,
        contents: &dyn ContentRepo,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<OpenedContent, ContentError> {
        self.record("objects.open_content");
        self.inner.open_content(contents, scope, content_id).await
    }
    async fn open_content_without_metadata(
        &self,
        contents: &dyn ContentRepo,
        scope: ContentScope,
        content_id: Uuid,
    ) -> Result<OpenedContent, ContentError> {
        self.record("objects.open_content_without_metadata");
        self.inner
            .open_content_without_metadata(contents, scope, content_id)
            .await
    }
}

/// 端口是 `Arc<dyn …>` 的服务 + 调用记录。顺带钉住 `Arc<T>` 的转发实现**也转发有默认实现的方法**:
/// 漏了的话,默认实现会直接调逐个的方法,记录里就没有那一笔合并调用(PG 的合并语句也就用不上)。
struct RecordedService {
    service: DynService,
    calls: Arc<Mutex<Vec<&'static str>>>,
}

impl RecordedService {
    fn new() -> Self {
        let calls: Arc<Mutex<Vec<&'static str>>> = Arc::default();
        let contents: Arc<dyn ContentRepo> = Arc::new(Recorded {
            inner: InMemoryContentRepo::new(),
            calls: Arc::clone(&calls),
        });
        let objects: Arc<dyn ObjectRepo> = Arc::new(Recorded {
            inner: InMemoryObjectRepo::new(),
            calls: Arc::clone(&calls),
        });
        let store: Arc<dyn ObjectStore> = Arc::new(UrlStore(InMemoryObjectStore::new()));
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let service = ContentService::builder(contents, objects, store)
            .clock(clock)
            .build();
        Self { service, calls }
    }

    /// 取走到现在为止的调用记录。
    fn take_calls(&self) -> Vec<&'static str> {
        mem::take(&mut *self.calls.lock().expect("调用记录的锁不应中毒"))
    }
}

/// 打开一条内容:合并方法本身 + 它的逐步写法对内容仓储的两次读(PG 实现没有后两笔)。
const OPEN: [&str; 3] = [
    "objects.open_content",
    "contents.get",
    "contents.get_metadata",
];

/// 不带元数据地打开:少最后那次读。
const OPEN_WITHOUT_METADATA: [&str; 2] = ["objects.open_content_without_metadata", "contents.get"];

/// 读字节的几条路都只打开一次内容,用不到元数据的不读它;打开之后(`*_opened`)不再碰仓储。
#[tokio::test]
async fn reads_open_the_content_once() {
    let recorded = RecordedService::new();
    let service = &recorded.service;
    let id = service
        .upload_content(SCOPE, upload_input(b"x"), None)
        .await
        .unwrap()
        .content
        .id;
    recorded.take_calls();

    service.preview_content(SCOPE, id).await.unwrap();
    assert_eq!(recorded.take_calls(), OPEN, "preview_content");
    service.download_url(SCOPE, id).await.unwrap();
    assert_eq!(recorded.take_calls(), OPEN, "download_url");
    let bare = OPEN_WITHOUT_METADATA;
    service.download_content(SCOPE, id).await.unwrap();
    assert_eq!(recorded.take_calls(), bare, "download_content");
    service.preview_url(SCOPE, id).await.unwrap();
    assert_eq!(recorded.take_calls(), bare, "preview_url");
    service.confirm_upload(SCOPE, id, None).await.unwrap();
    assert_eq!(recorded.take_calls(), bare, "已销账的再销一次");

    let opened = service.open_content(SCOPE, id).await.unwrap();
    assert_eq!(recorded.take_calls(), OPEN);
    service.download_opened(&opened).await.unwrap();
    service.preview_url_opened(&opened).await.unwrap();
    service.download_url_opened(&opened).await.unwrap();
    assert!(recorded.take_calls().is_empty(), "取好之后不再查库");
}

/// 不带元数据打开的内容:要用到元数据的签下载地址报 `Internal`(不会悄悄退回对象行上的原始文件名),别的照常。
#[tokio::test]
async fn opened_without_metadata_refuses_only_what_needs_it() {
    let recorded = RecordedService::new();
    let service = &recorded.service;
    let uploaded = service.upload_content(SCOPE, upload_input(b"x"), None);
    let id = uploaded.await.unwrap().content.id;
    recorded.take_calls();

    let opened = service
        .open_content_without_metadata(SCOPE, id)
        .await
        .unwrap();
    assert_eq!(recorded.take_calls(), OPEN_WITHOUT_METADATA);
    assert_eq!(&service.download_opened(&opened).await.unwrap()[..], b"x");
    assert!(service.preview_url_opened(&opened).await.unwrap().is_some());
    let signed = service.download_url_opened(&opened).await;
    assert!(matches!(signed, Err(ContentError::Internal(_))));
    service.confirm_opened(SCOPE, opened, None).await.unwrap();
    assert!(recorded.take_calls().is_empty(), "取好之后不再查库");
}

/// 编辑类用例各调一次仓储,不先读一遍。
#[tokio::test]
async fn edits_call_the_repository_once() {
    let recorded = RecordedService::new();
    let service = &recorded.service;
    let content = service
        .create_content(SCOPE, CreateContentInput::new(Uuid::now_v7()), None)
        .await
        .unwrap();
    assert_eq!(recorded.take_calls(), ["contents.create"]);
    service
        .update_content(SCOPE, content.id, UpdateContentInput::default(), None)
        .await
        .unwrap();
    assert_eq!(recorded.take_calls(), ["contents.update"]);
    service
        .set_content_metadata(SCOPE, SetContentMetadataInput::new(content.id))
        .await
        .unwrap();
    assert_eq!(recorded.take_calls(), ["contents.set_metadata"]);
    service
        .delete_content(SCOPE, content.id, None)
        .await
        .unwrap();
    assert_eq!(recorded.take_calls(), ["contents.soft_delete"]);
}

/// `Box<T>` 的转发实现同样转发合并方法。
#[tokio::test]
async fn boxed_object_repo_forwards_merged_methods() {
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let objects: Box<dyn ObjectRepo> = Box::new(Recorded {
        inner: InMemoryObjectRepo::new(),
        calls: Arc::clone(&calls),
    });
    let contents = InMemoryContentRepo::new();
    let missing = Uuid::now_v7();
    let opened = objects.open_content(&contents, SCOPE, missing).await;
    assert!(matches!(opened, Err(ContentError::NotFound)));
    let opened = objects.open_content_without_metadata(&contents, SCOPE, missing);
    assert!(matches!(opened.await, Err(ContentError::NotFound)));
    let calls = calls.lock().expect("调用记录的锁不应中毒");
    assert_eq!(
        *calls,
        [
            "objects.open_content",
            "objects.open_content_without_metadata"
        ]
    );
}
