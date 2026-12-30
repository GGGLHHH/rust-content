//! 服务层流程契约:一步上传、两步上传、读取、编辑各条流程的**对外结果**,内存与 PG 各跑一遍。
//!
//! 仓储怎么合并、发几条 SQL 都可以改,这里断言的东西不许变:返回值、四张表里落下的行、报哪一类错及其先后、
//! 中途失败留下什么、作用域隔离。断言只走公开 API(服务 + 两个仓储端口),不看内部分几步写。
//! 只有真数据库才会出的情况(库拒绝某个值、库里有认不出的状态、审计列)在 [`pg_only`]。

use std::mem;
use std::sync::{Arc, Mutex};

use anyhow::anyhow;
use async_trait::async_trait;
use bytes::Bytes;
use content::{
    Clock, Content, ContentError, ContentMetadata, ContentRepo, ContentScope, ContentService,
    ContentStatus, CreateContentInput, InMemoryObjectStore, NewContent, NewObject, Object,
    ObjectLocation, ObjectMetadata, ObjectRepo, ObjectStatus, ObjectStore, PrepareUploadInput,
    SetContentMetadataInput, StoredObjectMetadata, UpdateContentInput, UploadContentInput,
    UploadRequest,
};
use serde_json::json;
use time::OffsetDateTime;
use time::macros::datetime;
use uuid::Uuid;

use super::tenant;

/// 写进对象行的后端名。
const BACKEND: &str = "flow";

/// 注入时钟用的固定时刻(截到微秒:PG timestamptz 的精度)。
const T1: OffsetDateTime = datetime!(2030-01-02 03:04:05.123456 UTC);
const T2: OffsetDateTime = datetime!(2030-01-03 04:05:06.654321 UTC);
const T3: OffsetDateTime = datetime!(2030-01-04 05:06:07.000001 UTC);
const T4: OffsetDateTime = datetime!(2030-01-05 06:07:08.5 UTC);

/// 不允许读字节的内容状态。
const NOT_READABLE: [ContentStatus; 4] = [
    ContentStatus::Created,
    ContentStatus::Uploading,
    ContentStatus::Processing,
    ContentStatus::Failed,
];
/// 允许读字节的内容状态(= 已销账)。
const READABLE: [ContentStatus; 3] = [
    ContentStatus::Uploaded,
    ContentStatus::Processed,
    ContentStatus::Archived,
];

type FlowService =
    ContentService<Arc<dyn ContentRepo>, Arc<dyn ObjectRepo>, Arc<FlowStore>, Arc<ManualClock>>;

/// 手动拨的时钟。
struct ManualClock(Mutex<OffsetDateTime>);

impl ManualClock {
    fn set(&self, at: OffsetDateTime) {
        *self.0.lock().expect("时钟的锁不应中毒") = at;
    }
}

impl Clock for ManualClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().expect("时钟的锁不应中毒")
    }
}

/// 推字节的途中(两行已建、状态还没翻)别的请求插进来做的事。
#[derive(Clone, Copy)]
enum Interruption {
    SoftDeleteContent,
    SoftDeleteObject,
}

/// 让存储在某一步不按常理来。
#[derive(Clone, Default)]
struct StoreScript {
    upload_fails: bool,
    metadata_fails: bool,
    presign_fails: bool,
    /// 读回的元数据用它代替(`key` 仍是真实的)。
    stored: Option<StoredObjectMetadata>,
    /// 推完字节、返回之前插进来的动作。
    during_upload: Option<(ContentScope, Interruption)>,
}

/// 可控的对象存储:字节走内存实现;会签 URL(把 key / 文件名 / 类型写进 URL 方便断言);按 [`StoreScript`] 出状况;
/// 记下被调了哪些方法。
struct FlowStore {
    blobs: InMemoryObjectStore,
    contents: Arc<dyn ContentRepo>,
    objects: Arc<dyn ObjectRepo>,
    script: Mutex<StoreScript>,
    calls: Mutex<Vec<&'static str>>,
    /// 最近一次 [`Interruption`] 碰到的对象(上传失败时调用方拿不到它的 id)。
    interrupted: Mutex<Option<Object>>,
}

impl FlowStore {
    fn script(&self) -> StoreScript {
        self.script.lock().expect("脚本的锁不应中毒").clone()
    }

    fn set_script(&self, script: StoreScript) {
        *self.script.lock().expect("脚本的锁不应中毒") = script;
    }

    fn record(&self, call: &'static str) {
        self.calls.lock().expect("调用记录的锁不应中毒").push(call);
    }

    /// 取走到现在为止的调用记录。
    fn take_calls(&self) -> Vec<&'static str> {
        mem::take(&mut *self.calls.lock().expect("调用记录的锁不应中毒"))
    }

    fn take_interrupted(&self) -> Object {
        let taken = self.interrupted.lock().expect("锁不应中毒").take();
        taken.expect("推字节途中应插进来过一次")
    }

    async fn interrupt(&self, object_key: &str, scope: ContentScope, what: Interruption) {
        let location = location(object_key);
        let object = self
            .objects
            .get_by_location(scope, &location)
            .await
            .expect("推字节时对象行应已建好");
        match what {
            Interruption::SoftDeleteContent => {
                let deleted =
                    self.contents
                        .soft_delete(scope, object.content_id, T2, Some("other"));
                deleted.await.expect("推字节时内容行应还在");
            }
            Interruption::SoftDeleteObject => {
                let deleted = self
                    .objects
                    .soft_delete(scope, object.id, T2, Some("other"));
                deleted.await.expect("推字节时对象行应还在");
            }
        }
        *self.interrupted.lock().expect("锁不应中毒") = Some(object);
    }
}

#[async_trait]
impl ObjectStore for FlowStore {
    async fn upload(&self, request: UploadRequest, data: Bytes) -> Result<(), ContentError> {
        self.record("upload");
        let script = self.script();
        if script.upload_fails {
            return Err(ContentError::Storage(anyhow!("put failed")));
        }
        let object_key = request.object_key.clone();
        self.blobs.upload(request, data).await?;
        if let Some((scope, what)) = script.during_upload {
            self.interrupt(&object_key, scope, what).await;
        }
        Ok(())
    }

    async fn download(&self, object_key: &str) -> Result<Bytes, ContentError> {
        self.record("download");
        self.blobs.download(object_key).await
    }

    async fn delete(&self, object_key: &str) -> Result<(), ContentError> {
        self.record("delete");
        self.blobs.delete(object_key).await
    }

    async fn metadata(&self, object_key: &str) -> Result<StoredObjectMetadata, ContentError> {
        self.record("metadata");
        let script = self.script();
        if script.metadata_fails {
            return Err(ContentError::Storage(anyhow!("head failed")));
        }
        let actual = self.blobs.metadata(object_key).await?;
        Ok(script.stored.unwrap_or(actual))
    }

    async fn upload_url(
        &self,
        object_key: &str,
        mime_type: Option<&str>,
    ) -> Result<Option<String>, ContentError> {
        self.record("upload_url");
        if self.script().presign_fails {
            return Err(ContentError::Storage(anyhow!("presign failed")));
        }
        Ok(Some(format!(
            "put/{object_key}?mime={}",
            mime_type.unwrap_or("-")
        )))
    }

    async fn download_url(
        &self,
        object_key: &str,
        download_filename: Option<&str>,
    ) -> Result<Option<String>, ContentError> {
        self.record("download_url");
        if self.script().presign_fails {
            return Err(ContentError::Storage(anyhow!("presign failed")));
        }
        Ok(Some(format!(
            "get/{object_key}?dl={}",
            download_filename.unwrap_or("-")
        )))
    }

    async fn preview_url(&self, object_key: &str) -> Result<Option<String>, ContentError> {
        self.record("preview_url");
        if self.script().presign_fails {
            return Err(ContentError::Storage(anyhow!("presign failed")));
        }
        Ok(Some(format!("get/{object_key}?inline")))
    }
}

/// 一条内容在库里的全貌(四张表)。前后各取一次,就能断言「只变了什么 / 什么都没变」。
#[derive(Clone, Debug, PartialEq)]
struct Snapshot {
    content: Option<Content>,
    metadata: Option<ContentMetadata>,
    objects: Vec<(Object, Option<ObjectMetadata>)>,
}

/// 一套待测的东西:服务 + 它用的两个仓储、存储、时钟。
struct Flow {
    service: FlowService,
    contents: Arc<dyn ContentRepo>,
    objects: Arc<dyn ObjectRepo>,
    store: Arc<FlowStore>,
    clock: Arc<ManualClock>,
}

impl Flow {
    fn new(contents: Arc<dyn ContentRepo>, objects: Arc<dyn ObjectRepo>) -> Self {
        let store = Arc::new(FlowStore {
            blobs: InMemoryObjectStore::new(),
            contents: Arc::clone(&contents),
            objects: Arc::clone(&objects),
            script: Mutex::default(),
            calls: Mutex::default(),
            interrupted: Mutex::default(),
        });
        let clock = Arc::new(ManualClock(Mutex::new(T1)));
        let service = ContentService::builder(
            Arc::clone(&contents),
            Arc::clone(&objects),
            Arc::clone(&store),
        )
        .backend_name(BACKEND)
        .clock(Arc::clone(&clock))
        .build();
        Self {
            service,
            contents,
            objects,
            store,
            clock,
        }
    }

    /// 时钟拨回 T1、存储恢复正常、清空调用记录:一段新的场景开始。
    fn reset(&self) {
        self.clock.set(T1);
        self.store.set_script(StoreScript::default());
        self.store.take_calls();
    }

    async fn snapshot(&self, scope: ContentScope, content_id: Uuid) -> Snapshot {
        let mut objects = Vec::new();
        for object in self
            .objects
            .list_by_content(scope, content_id)
            .await
            .unwrap()
        {
            let metadata = found(self.objects.get_metadata(scope, object.id).await);
            objects.push((object, metadata));
        }
        Snapshot {
            content: found(self.contents.get(scope, content_id).await),
            metadata: found(self.contents.get_metadata(scope, content_id).await),
            objects,
        }
    }

    /// 四个读字节的入口(下载 / 预览 × 字节 / 签名地址)各报哪一类错。
    async fn read_kinds(&self, scope: ContentScope, content_id: Uuid) -> [&'static str; 4] {
        [
            kind(&self.service.download_content(scope, content_id).await),
            kind(&self.service.preview_content(scope, content_id).await),
            kind(&self.service.preview_url(scope, content_id).await),
            kind(&self.service.download_url(scope, content_id).await),
        ]
    }

    /// 不经服务,直接铺一条 `status` 状态的内容行。
    async fn seed_content(&self, scope: ContentScope, status: ContentStatus) -> Content {
        let created = self
            .contents
            .create(scope, NewContent::new(Uuid::now_v7(), T1), None)
            .await
            .unwrap();
        self.contents
            .set_status(scope, created.id, status, T1, None)
            .await
            .unwrap();
        self.contents.get(scope, created.id).await.unwrap()
    }

    /// 模拟客户端拿凭证直传:直接往存储写 `object_key` 的字节(不计入调用记录)。
    async fn put_bytes(&self, object_key: &str, data: &'static [u8]) {
        let request = UploadRequest::new(object_key.to_owned());
        let put = self.store.blobs.upload(request, Bytes::from_static(data));
        put.await.unwrap();
    }

    /// 不经服务,直接铺一个 `status` 状态的对象行,并把 `data` 放进存储。
    async fn seed_object(
        &self,
        scope: ContentScope,
        content_id: Uuid,
        status: ObjectStatus,
        data: &'static [u8],
    ) -> Object {
        let key = format!("seed/{content_id}/{}", Uuid::now_v7());
        let mut object = NewObject::new(content_id, location(&key), T1);
        object.file_name = Some("object.bin".to_owned());
        let created = self.objects.create(scope, object, None).await.unwrap();
        self.objects
            .set_status(scope, created.id, status, T1, None)
            .await
            .unwrap();
        self.put_bytes(&key, data).await;
        self.objects.get(scope, created.id).await.unwrap()
    }
}

fn location(object_key: &str) -> ObjectLocation {
    ObjectLocation {
        storage_backend_name: BACKEND.to_owned(),
        object_key: object_key.to_owned(),
    }
}

/// `NotFound` → `None`;别的错误直接让测试失败。
fn found<T>(result: Result<T, ContentError>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(ContentError::NotFound) => None,
        Err(error) => panic!("读回时不该出别的错: {error:?}"),
    }
}

/// 错误的种类名(只比报哪一类错,不比消息)。
fn kind<T>(result: &Result<T, ContentError>) -> &'static str {
    match result {
        Ok(_) => "Ok",
        Err(ContentError::NotFound) => "NotFound",
        Err(ContentError::NotReady(_)) => "NotReady",
        Err(ContentError::InvalidStatus(_)) => "InvalidStatus",
        Err(ContentError::InvalidInput(_)) => "InvalidInput",
        Err(ContentError::Conflict(_)) => "Conflict",
        Err(ContentError::Storage(_)) => "Storage",
        Err(ContentError::Internal(_)) => "Internal",
        Err(_) => "Other",
    }
}

/// 字段都填满的一步上传入参。
fn full_upload(owner: Uuid, data: &'static [u8]) -> UploadContentInput {
    let mut input = UploadContentInput::new(owner, Bytes::from_static(data));
    input.owner_type = Some("user".to_owned());
    input.name = Some("doc".to_owned());
    input.description = Some("描述".to_owned());
    input.document_type = Some("pdf".to_owned());
    input.file_name = Some("doc.txt".to_owned());
    input.mime_type = Some("text/plain".to_owned());
    input.tags = vec!["a".to_owned(), "b".to_owned()];
    input.custom_metadata = Some(json!({"k": 1}));
    input
}

/// 字段都填满的两步上传入参。
fn full_prepare(owner: Uuid) -> PrepareUploadInput {
    let mut input = PrepareUploadInput::new(owner);
    input.owner_type = Some("user".to_owned());
    input.name = Some("doc".to_owned());
    input.description = Some("描述".to_owned());
    input.document_type = Some("pdf".to_owned());
    input.file_name = Some("doc.txt".to_owned());
    input.mime_type = Some("text/plain".to_owned());
    input.tags = vec!["a".to_owned(), "b".to_owned()];
    input.custom_metadata = Some(json!({"k": 1}));
    input
}

/// [`full_upload`] / [`full_prepare`] 应建出的内容行(`created_at` = `updated_at` = T1)。
fn full_content(id: Uuid, scope: ContentScope, owner: Uuid, status: ContentStatus) -> Content {
    let mut new = NewContent::new(owner, T1);
    new.owner_type = Some("user".to_owned());
    new.name = Some("doc".to_owned());
    new.description = Some("描述".to_owned());
    new.document_type = Some("pdf".to_owned());
    new.derivation_type = Some("original".to_owned());
    let mut content = Content::new(id, scope, new);
    content.status = status;
    content
}

/// 对应的对象行。
fn full_object(id: Uuid, content_id: Uuid, object_key: &str, status: ObjectStatus) -> Object {
    let mut new = NewObject::new(content_id, location(object_key), T1);
    new.file_name = Some("doc.txt".to_owned());
    let mut object = Object::new(id, new);
    object.status = status;
    object
}

/// 对应的内容元数据(字节数、类型由各用例再填)。
fn full_metadata(content_id: Uuid) -> ContentMetadata {
    let mut metadata = ContentMetadata::new(content_id, T1);
    metadata.tags = vec!["a".to_owned(), "b".to_owned()];
    metadata.file_name = Some("doc.txt".to_owned());
    metadata.metadata = json!({"k": 1});
    metadata
}

/// 存储读回的元数据。
fn stored(size: i64, content_type: Option<&str>, etag: Option<&str>) -> StoredObjectMetadata {
    let mut stored = StoredObjectMetadata::new("k".to_owned(), size);
    stored.content_type = content_type.map(str::to_owned);
    stored.etag = etag.map(str::to_owned);
    stored
}

/// 本作用域前缀下的一个显式 key。
fn scoped_key(scope: ContentScope, owner: Uuid) -> String {
    let leaf = Uuid::now_v7();
    match scope.tenant_id() {
        Some(tenant_id) => format!("tenants/{tenant_id}/explicit/{leaf}"),
        None => format!("personal/{owner}/explicit/{leaf}"),
    }
}

// ───── 一步上传 ─────

/// 一步上传成功:返回值逐字段正确、等于随后读回的,四张表的行齐全,存储只推一次、读一次元数据。
async fn one_step_upload(flow: &Flow) {
    for scope in [tenant(), ContentScope::Personal] {
        flow.reset();
        let owner = Uuid::now_v7();
        flow.store.set_script(StoreScript {
            stored: Some(stored(7, Some("text/x-stored"), Some("etag-1"))),
            ..StoreScript::default()
        });
        let outcome = flow
            .service
            .upload_content(scope, full_upload(owner, b"hello"), Some("alice"))
            .await
            .unwrap();
        let (content, object) = (outcome.content, outcome.object);
        assert_eq!(
            content,
            full_content(content.id, scope, owner, ContentStatus::Uploaded)
        );
        let key_head = match scope.tenant_id() {
            Some(tenant_id) => format!("tenants/{tenant_id}/{}/", content.id),
            None => format!("personal/{owner}/{}/", content.id),
        };
        assert!(
            object.object_key.starts_with(&key_head),
            "{}",
            object.object_key
        );
        assert_eq!(
            object,
            full_object(
                object.id,
                content.id,
                &object.object_key,
                ObjectStatus::Uploaded
            )
        );
        assert_eq!(flow.store.take_calls(), ["upload", "metadata"]);

        // 存储读回的大小 / 类型优先于调用方声明的
        let mut metadata = full_metadata(content.id);
        metadata.file_size = Some(7);
        metadata.mime_type = Some("text/x-stored".to_owned());
        let mut object_metadata = ObjectMetadata::new(object.id, T1);
        object_metadata.size_bytes = Some(7);
        object_metadata.mime_type = Some("text/x-stored".to_owned());
        object_metadata.etag = Some("etag-1".to_owned());
        assert_eq!(
            flow.snapshot(scope, content.id).await,
            Snapshot {
                content: Some(content.clone()),
                metadata: Some(metadata),
                objects: vec![(object, Some(object_metadata))],
            }
        );
        let bytes = flow.service.download_content(scope, content.id).await;
        assert_eq!(&bytes.unwrap()[..], b"hello");
    }
}

/// 只给必填项、零字节、不带审计主体;读回的类型缺失时用调用方声明的;读不回元数据(HEAD 失败)不影响上传成功。
async fn one_step_upload_falls_back_to_declared_metadata(flow: &Flow) {
    let scope = tenant();
    // 最少的入参
    flow.reset();
    let owner = Uuid::now_v7();
    let minimal = UploadContentInput::new(owner, Bytes::new());
    let outcome = flow
        .service
        .upload_content(scope, minimal, None)
        .await
        .unwrap();
    let mut new = NewContent::new(owner, T1);
    new.derivation_type = Some("original".to_owned());
    let mut content = Content::new(outcome.content.id, scope, new);
    content.status = ContentStatus::Uploaded;
    assert_eq!(outcome.content, content);
    let mut metadata = ContentMetadata::new(content.id, T1);
    metadata.file_size = Some(0);
    let mut object_metadata = ObjectMetadata::new(outcome.object.id, T1);
    object_metadata.size_bytes = Some(0);
    assert_eq!(
        flow.snapshot(scope, content.id).await,
        Snapshot {
            content: Some(content),
            metadata: Some(metadata),
            objects: vec![(outcome.object, Some(object_metadata))],
        }
    );

    // 存储没记类型 → 用声明的;HEAD 失败 → 大小用字节长度、没有 etag
    for script in [
        StoreScript {
            stored: Some(stored(5, None, None)),
            ..StoreScript::default()
        },
        StoreScript {
            metadata_fails: true,
            ..StoreScript::default()
        },
    ] {
        flow.reset();
        flow.store.set_script(script);
        let outcome = flow
            .service
            .upload_content(scope, full_upload(Uuid::now_v7(), b"hello"), None)
            .await
            .unwrap();
        assert_eq!(outcome.content.status, ContentStatus::Uploaded);
        assert_eq!(outcome.object.status, ObjectStatus::Uploaded);
        let snapshot = flow.snapshot(scope, outcome.content.id).await;
        let metadata = snapshot.metadata.expect("内容元数据应写下");
        assert_eq!(metadata.file_size, Some(5));
        assert_eq!(metadata.mime_type.as_deref(), Some("text/plain"));
        let object_metadata = snapshot.objects[0].1.clone().expect("对象元数据应写下");
        assert_eq!(object_metadata.size_bytes, Some(5));
        assert_eq!(object_metadata.mime_type.as_deref(), Some("text/plain"));
        assert_eq!(object_metadata.etag, None);
    }
}

/// 推字节失败 → `Storage`:两行留在 created、没有元数据、不再读存储;nil 租户 → `InvalidInput`,什么都不留。
async fn one_step_upload_store_failure_leaves_created_rows(flow: &Flow) {
    for scope in [tenant(), ContentScope::Personal] {
        flow.reset();
        let owner = Uuid::now_v7();
        flow.store.set_script(StoreScript {
            upload_fails: true,
            ..StoreScript::default()
        });
        let result = flow
            .service
            .upload_content(scope, full_upload(owner, b"hello"), Some("alice"))
            .await;
        assert_eq!(kind(&result), "Storage");
        assert_eq!(flow.store.take_calls(), ["upload"]);
        let listed = flow.service.list_content(scope, owner).await.unwrap();
        assert_eq!(listed.len(), 1, "行先于字节:推字节失败留下一条内容");
        let content = full_content(listed[0].id, scope, owner, ContentStatus::Created);
        let snapshot = flow.snapshot(scope, content.id).await;
        assert_eq!(snapshot.content, Some(content.clone()));
        assert_eq!(snapshot.metadata, None);
        assert_eq!(snapshot.objects.len(), 1);
        let (object, object_metadata) = &snapshot.objects[0];
        assert_eq!(
            *object,
            full_object(
                object.id,
                content.id,
                &object.object_key,
                ObjectStatus::Created
            )
        );
        assert_eq!(*object_metadata, None);
        assert_eq!(flow.read_kinds(scope, content.id).await, ["NotReady"; 4]);
    }

    flow.reset();
    let owner = Uuid::now_v7();
    let nil = ContentScope::Tenant(Uuid::nil());
    let uploaded = flow
        .service
        .upload_content(nil, full_upload(owner, b"x"), None)
        .await;
    assert_eq!(kind(&uploaded), "InvalidInput");
    let prepared = flow
        .service
        .prepare_upload(nil, full_prepare(owner), None)
        .await;
    assert_eq!(kind(&prepared), "InvalidInput");
    assert!(flow.store.take_calls().is_empty(), "被拒的请求不碰存储");
}

/// 显式 key 撞上存活对象 → `Conflict`:不推字节、原来的字节不动;内容行已先建好,留下一条没有对象的 created 内容。
/// 对象软删后 key 可以再用。两步上传的开账同样。
async fn duplicate_object_key_is_conflict(flow: &Flow) {
    for scope in [tenant(), ContentScope::Personal] {
        flow.reset();
        let owner = Uuid::now_v7();
        let key = scoped_key(scope, owner);
        let mut first = full_upload(owner, b"first");
        first.object_key = Some(key.clone());
        let first = flow
            .service
            .upload_content(scope, first, None)
            .await
            .unwrap();
        assert_eq!(first.object.object_key, key);
        let before = flow.snapshot(scope, first.content.id).await;
        flow.store.take_calls();

        let mut second = full_upload(owner, b"second");
        second.object_key = Some(key.clone());
        let second = flow.service.upload_content(scope, second, None).await;
        assert_eq!(kind(&second), "Conflict");
        let mut third = full_prepare(owner);
        third.object_key = Some(key.clone());
        let third = flow.service.prepare_upload(scope, third, None).await;
        assert_eq!(kind(&third), "Conflict");
        assert!(flow.store.take_calls().is_empty(), "撞 key 时不碰存储");
        assert_eq!(flow.snapshot(scope, first.content.id).await, before);
        let bytes = flow.service.download_content(scope, first.content.id).await;
        assert_eq!(&bytes.unwrap()[..], b"first");

        let listed = flow.service.list_content(scope, owner).await.unwrap();
        assert_eq!(listed.len(), 3, "撞 key 的两次各留下一条内容行");
        for orphan in &listed[..2] {
            let expected = Snapshot {
                content: Some(full_content(
                    orphan.id,
                    scope,
                    owner,
                    ContentStatus::Created,
                )),
                metadata: None,
                objects: Vec::new(),
            };
            assert_eq!(flow.snapshot(scope, orphan.id).await, expected);
        }

        flow.objects
            .soft_delete(scope, first.object.id, T2, None)
            .await
            .unwrap();
        let mut again = full_upload(owner, b"again");
        again.object_key = Some(key.clone());
        let again = flow
            .service
            .upload_content(scope, again, None)
            .await
            .unwrap();
        assert_eq!(again.object.object_key, key, "软删后 key 可以再用");
    }
}

/// 推字节途中内容 / 对象被别的请求软删 → `NotFound`,各表停在原来那几步走到的地方。
async fn soft_delete_during_upload_is_not_found(flow: &Flow) {
    let scope = tenant();
    // 内容被删:对象已翻 uploaded、对象元数据已写;内容元数据不写(父行不在了)
    flow.reset();
    flow.store.set_script(StoreScript {
        during_upload: Some((scope, Interruption::SoftDeleteContent)),
        ..StoreScript::default()
    });
    let result = flow
        .service
        .upload_content(scope, full_upload(Uuid::now_v7(), b"hello"), None)
        .await;
    assert_eq!(kind(&result), "NotFound");
    let object = flow.store.take_interrupted();
    let snapshot = flow.snapshot(scope, object.content_id).await;
    assert_eq!(snapshot.content, None);
    assert_eq!(snapshot.metadata, None);
    assert_eq!(snapshot.objects.len(), 1);
    assert_eq!(snapshot.objects[0].0.status, ObjectStatus::Uploaded);
    let object_metadata = snapshot.objects[0].1.as_ref().expect("对象元数据应已写下");
    assert_eq!(object_metadata.size_bytes, Some(5));

    // 对象被删:内容停在 created,两份元数据都没写
    flow.reset();
    flow.store.set_script(StoreScript {
        during_upload: Some((scope, Interruption::SoftDeleteObject)),
        ..StoreScript::default()
    });
    let owner = Uuid::now_v7();
    let result = flow
        .service
        .upload_content(scope, full_upload(owner, b"hello"), None)
        .await;
    assert_eq!(kind(&result), "NotFound");
    let object = flow.store.take_interrupted();
    let expected = Snapshot {
        content: Some(full_content(
            object.content_id,
            scope,
            owner,
            ContentStatus::Created,
        )),
        metadata: None,
        objects: Vec::new(),
    };
    assert_eq!(flow.snapshot(scope, object.content_id).await, expected);
    assert!(found(flow.objects.get_metadata(scope, object.id).await).is_none());
}

// ───── 两步上传 ─────

/// 两步上传全程:开账(行 + 声明的元数据 + 凭证)→ 传完前读不了、销不了账 → 期间用户改了元数据 → 销账只补大小 →
/// 重复销账什么都不写。
async fn two_step_upload(flow: &Flow) {
    for scope in [tenant(), ContentScope::Personal] {
        flow.reset();
        let owner = Uuid::now_v7();
        let prepared = flow
            .service
            .prepare_upload(scope, full_prepare(owner), Some("alice"))
            .await
            .unwrap();
        let (content, object) = (prepared.content, prepared.object);
        assert_eq!(
            content,
            full_content(content.id, scope, owner, ContentStatus::Created)
        );
        assert_eq!(
            object,
            full_object(
                object.id,
                content.id,
                &object.object_key,
                ObjectStatus::Created
            )
        );
        assert_eq!(
            prepared.upload_url,
            Some(format!("put/{}?mime=text/plain", object.object_key))
        );
        let mut metadata = full_metadata(content.id);
        metadata.mime_type = Some("text/plain".to_owned());
        let opened = Snapshot {
            content: Some(content.clone()),
            metadata: Some(metadata.clone()),
            objects: vec![(object.clone(), None)],
        };
        assert_eq!(flow.snapshot(scope, content.id).await, opened);
        assert_eq!(flow.read_kinds(scope, content.id).await, ["NotReady"; 4]);

        // 字节没到就销账 → NotReady,什么都不动
        flow.clock.set(T2);
        let early = flow.service.confirm_upload(scope, content.id, None).await;
        assert_eq!(kind(&early), "NotReady");
        assert_eq!(flow.snapshot(scope, content.id).await, opened);

        // 销账之前用户改了元数据
        let mut edited = SetContentMetadataInput::new(content.id);
        edited.tags = vec!["edited".to_owned()];
        edited.file_name = Some("renamed.txt".to_owned());
        edited.mime_type = Some("text/markdown".to_owned());
        edited.checksum = Some("c".to_owned());
        edited.checksum_algorithm = Some("sha256".to_owned());
        edited.metadata = json!({"edited": true});
        flow.service
            .set_content_metadata(scope, edited)
            .await
            .unwrap();
        let edited = flow
            .service
            .get_content_metadata(scope, content.id)
            .await
            .unwrap();
        assert_eq!((edited.created_at, edited.updated_at), (T1, T2));

        // 客户端传完字节 → 销账
        flow.clock.set(T3);
        flow.put_bytes(&object.object_key, b"two-step").await;
        flow.store.set_script(StoreScript {
            stored: Some(stored(8, Some("text/x-stored"), Some("etag-2"))),
            ..StoreScript::default()
        });
        flow.store.take_calls();
        let confirmed = flow
            .service
            .confirm_upload(scope, content.id, Some("bob"))
            .await
            .unwrap();
        assert_eq!(flow.store.take_calls(), ["metadata"]);
        let mut settled_content = content.clone();
        settled_content.status = ContentStatus::Uploaded;
        settled_content.updated_at = T3;
        assert_eq!(confirmed, settled_content);
        let mut settled_object = object.clone();
        settled_object.status = ObjectStatus::Uploaded;
        settled_object.updated_at = T3;
        let mut object_metadata = ObjectMetadata::new(object.id, T3);
        object_metadata.size_bytes = Some(8);
        object_metadata.mime_type = Some("text/x-stored".to_owned());
        object_metadata.etag = Some("etag-2".to_owned());
        // 内容元数据只补大小:标签、文件名、类型、校验和、自由表单都是用户改过的那份
        let mut settled_metadata = edited.clone();
        settled_metadata.file_size = Some(8);
        settled_metadata.updated_at = T3;
        let settled = Snapshot {
            content: Some(settled_content.clone()),
            metadata: Some(settled_metadata),
            objects: vec![(settled_object, Some(object_metadata))],
        };
        assert_eq!(flow.snapshot(scope, content.id).await, settled);

        // 再销一次:原样返回,不写库、不碰存储
        flow.clock.set(T4);
        let again = flow.service.confirm_upload(scope, content.id, None).await;
        assert_eq!(again.unwrap(), settled_content);
        assert!(flow.store.take_calls().is_empty());
        assert_eq!(flow.snapshot(scope, content.id).await, settled);
    }
}

/// 销账的各种起点:没有对象 / 对象已翻、内容没翻 / 前面有销不了的对象 / 没有内容元数据 / 已有对象元数据 / 状态已推进。
async fn confirm_upload_starting_points(flow: &Flow) {
    let scope = tenant();
    flow.reset();
    let empty = flow.seed_content(scope, ContentStatus::Created).await;
    let result = flow.service.confirm_upload(scope, empty.id, None).await;
    assert_eq!(kind(&result), "NotFound", "没有可销账的对象");
    flow.seed_object(scope, empty.id, ObjectStatus::Failed, b"x")
        .await;
    let result = flow.service.confirm_upload(scope, empty.id, None).await;
    assert_eq!(kind(&result), "NotFound", "失败的对象不能销账");

    // 第一个 created / uploaded 的对象(按建序)被销账,别的对象不动
    for first in [ObjectStatus::Created, ObjectStatus::Uploaded] {
        flow.reset();
        let content = flow.seed_content(scope, ContentStatus::Failed).await;
        let skipped = flow
            .seed_object(scope, content.id, ObjectStatus::Processing, b"0")
            .await;
        let target = flow.seed_object(scope, content.id, first, b"12").await;
        let later = flow
            .seed_object(scope, content.id, ObjectStatus::Created, b"345")
            .await;
        // 已有一行对象元数据:销账覆盖它,但保留原来的 created_at
        flow.objects
            .set_metadata(scope, ObjectMetadata::new(target.id, T1))
            .await
            .unwrap();
        flow.clock.set(T2);
        let confirmed = flow
            .service
            .confirm_upload(scope, content.id, None)
            .await
            .unwrap();
        let mut settled_content = content.clone();
        settled_content.status = ContentStatus::Uploaded;
        settled_content.updated_at = T2;
        assert_eq!(confirmed, settled_content);
        let mut settled = target.clone();
        settled.status = ObjectStatus::Uploaded;
        settled.updated_at = T2;
        let mut object_metadata = ObjectMetadata::new(target.id, T1);
        object_metadata.size_bytes = Some(2);
        object_metadata.updated_at = T2;
        assert_eq!(
            flow.snapshot(scope, content.id).await,
            Snapshot {
                content: Some(settled_content),
                metadata: None, // 本来没有内容元数据 → 不凭空建一行
                objects: vec![
                    (skipped, None),
                    (settled, Some(object_metadata)),
                    (later, None)
                ],
            }
        );
    }

    // 已推进的状态原样返回,不倒回 uploaded
    for status in READABLE {
        flow.reset();
        let content = flow.seed_content(scope, status).await;
        flow.clock.set(T2);
        let confirmed = flow.service.confirm_upload(scope, content.id, None).await;
        assert_eq!(confirmed.unwrap(), content);
        assert!(flow.store.take_calls().is_empty());
    }
}

/// 签凭证失败 → `Storage`:账已经建好,留着。
async fn prepare_upload_presign_failure_keeps_rows(flow: &Flow) {
    let scope = tenant();
    flow.reset();
    flow.store.set_script(StoreScript {
        presign_fails: true,
        ..StoreScript::default()
    });
    let owner = Uuid::now_v7();
    let result = flow
        .service
        .prepare_upload(scope, full_prepare(owner), None)
        .await;
    assert_eq!(kind(&result), "Storage");
    let listed = flow.service.list_content(scope, owner).await.unwrap();
    assert_eq!(listed.len(), 1);
    let snapshot = flow.snapshot(scope, listed[0].id).await;
    assert_eq!(snapshot.objects.len(), 1);
    assert!(snapshot.metadata.is_some());
}

// ───── 读取 ─────

/// 四个读入口的错误先后:作用域不合法 → 看不见(不存在 / 别的作用域 / 已软删)→ 状态不允许 → 没有已上传的对象。
async fn read_guard_order(flow: &Flow) {
    flow.reset();
    let (scope, other) = (tenant(), tenant());
    let nil = ContentScope::Tenant(Uuid::nil());
    assert_eq!(
        flow.read_kinds(nil, Uuid::now_v7()).await,
        ["InvalidInput"; 4]
    );
    assert_eq!(
        flow.read_kinds(scope, Uuid::now_v7()).await,
        ["NotFound"; 4]
    );

    // 状态不允许:有没有对象都是 NotReady(先判状态,后找对象)
    for status in NOT_READABLE {
        let content = flow.seed_content(scope, status).await;
        assert_eq!(
            flow.read_kinds(scope, content.id).await,
            ["NotReady"; 4],
            "{status} 且没有对象"
        );
        flow.seed_object(scope, content.id, ObjectStatus::Uploaded, b"x")
            .await;
        assert_eq!(
            flow.read_kinds(scope, content.id).await,
            ["NotReady"; 4],
            "{status} 但有已上传的对象"
        );
        // 别的作用域先判「看不见」,不会露出 NotReady
        assert_eq!(flow.read_kinds(other, content.id).await, ["NotFound"; 4]);
    }

    for status in READABLE {
        let content = flow.seed_content(scope, status).await;
        assert_eq!(
            flow.read_kinds(scope, content.id).await,
            ["NotFound"; 4],
            "{status} 但没有对象"
        );
        for unusable in [
            ObjectStatus::Created,
            ObjectStatus::Uploading,
            ObjectStatus::Processing,
            ObjectStatus::Processed,
            ObjectStatus::Failed,
        ] {
            flow.seed_object(scope, content.id, unusable, b"x").await;
        }
        assert_eq!(
            flow.read_kinds(scope, content.id).await,
            ["NotFound"; 4],
            "{status} 但没有已上传的对象"
        );
        flow.seed_object(scope, content.id, ObjectStatus::Uploaded, b"x")
            .await;
        assert_eq!(flow.read_kinds(scope, content.id).await, ["Ok"; 4]);
        for invisible in [other, ContentScope::Personal] {
            assert_eq!(
                flow.read_kinds(invisible, content.id).await,
                ["NotFound"; 4]
            );
        }
        flow.contents
            .soft_delete(scope, content.id, T2, None)
            .await
            .unwrap();
        assert_eq!(
            flow.read_kinds(scope, content.id).await,
            ["NotFound"; 4],
            "软删后"
        );
    }

    // 个人内容对租户同样不可见
    let personal = ContentScope::Personal;
    let content = flow.seed_content(personal, ContentStatus::Uploaded).await;
    flow.seed_object(personal, content.id, ObjectStatus::Uploaded, b"x")
        .await;
    assert_eq!(flow.read_kinds(personal, content.id).await, ["Ok"; 4]);
    assert_eq!(flow.read_kinds(scope, content.id).await, ["NotFound"; 4]);

    // 签名 / 取字节真失败是 Storage,排在上面这些判断之后
    flow.store.set_script(StoreScript {
        presign_fails: true,
        ..StoreScript::default()
    });
    assert_eq!(
        flow.read_kinds(personal, content.id).await,
        ["Ok", "Ok", "Storage", "Storage"]
    );
    assert_eq!(flow.read_kinds(scope, content.id).await, ["NotFound"; 4]);
}

/// 有几个已上传对象时取**最早建的**那个;它被软删就取下一个。
async fn reads_use_first_uploaded_object(flow: &Flow) {
    flow.reset();
    let scope = tenant();
    let content = flow.seed_content(scope, ContentStatus::Uploaded).await;
    flow.seed_object(scope, content.id, ObjectStatus::Created, b"0")
        .await;
    let first = flow
        .seed_object(scope, content.id, ObjectStatus::Uploaded, b"1")
        .await;
    let second = flow
        .seed_object(scope, content.id, ObjectStatus::Uploaded, b"2")
        .await;
    for (object, data) in [(&first, b"1"), (&second, b"2")] {
        let bytes = flow.service.download_content(scope, content.id).await;
        assert_eq!(&bytes.unwrap()[..], data);
        let preview = flow.service.preview_content(scope, content.id).await;
        assert_eq!(&preview.unwrap().data[..], data);
        let url = flow.service.preview_url(scope, content.id).await;
        assert_eq!(
            url.unwrap(),
            Some(format!("get/{}?inline", object.object_key))
        );
        let url = flow.service.download_url(scope, content.id).await;
        assert_eq!(
            url.unwrap(),
            Some(format!("get/{}?dl=object.bin", object.object_key))
        );
        flow.objects
            .soft_delete(scope, object.id, T2, None)
            .await
            .unwrap();
    }
    assert_eq!(flow.read_kinds(scope, content.id).await, ["NotFound"; 4]);
}

/// 下载用的文件名:内容元数据里的优先,没有元数据 / 元数据没写文件名 → 对象行上的,都没有 → 不带。预览带回元数据。
async fn metadata_in_reads(flow: &Flow) {
    flow.reset();
    let scope = tenant();
    let content = flow.seed_content(scope, ContentStatus::Uploaded).await;
    let object = flow
        .seed_object(scope, content.id, ObjectStatus::Uploaded, b"1")
        .await;
    let url = |name: &str| Some(format!("get/{}?dl={name}", object.object_key));

    let download = flow.service.download_url(scope, content.id).await;
    assert_eq!(download.unwrap(), url("object.bin"), "没有元数据");
    let preview = flow.service.preview_content(scope, content.id).await;
    assert_eq!(preview.unwrap().metadata, None);

    let mut input = SetContentMetadataInput::new(content.id);
    flow.service
        .set_content_metadata(scope, input.clone())
        .await
        .unwrap();
    let download = flow.service.download_url(scope, content.id).await;
    assert_eq!(download.unwrap(), url("object.bin"), "元数据没写文件名");

    input.file_name = Some("改名.txt".to_owned());
    flow.service
        .set_content_metadata(scope, input)
        .await
        .unwrap();
    let download = flow.service.download_url(scope, content.id).await;
    assert_eq!(download.unwrap(), url("改名.txt"));
    let preview = flow.service.preview_content(scope, content.id).await;
    let metadata = preview.unwrap().metadata.expect("预览应带回元数据");
    assert_eq!(metadata.file_name.as_deref(), Some("改名.txt"));

    let nameless = flow.seed_content(scope, ContentStatus::Uploaded).await;
    let key = format!("seed/{}", Uuid::now_v7());
    let created = flow
        .objects
        .create(scope, NewObject::new(nameless.id, location(&key), T1), None)
        .await
        .unwrap();
    flow.objects
        .set_status(scope, created.id, ObjectStatus::Uploaded, T1, None)
        .await
        .unwrap();
    let download = flow.service.download_url(scope, nameless.id).await;
    assert_eq!(download.unwrap(), Some(format!("get/{key}?dl=-")));
}

/// 先打开再用 `*_opened` 方法,和按 id 的同名方法结果一样(含报哪一类错);不带元数据打开的,只有签下载地址不能用
/// —— 而且状态、对象的判断仍排在它前面。
async fn opened_methods_match_by_id_methods(flow: &Flow) {
    for scope in [tenant(), ContentScope::Personal] {
        flow.reset();
        for status in NOT_READABLE.into_iter().chain(READABLE) {
            let content = flow.seed_content(scope, status).await;
            for object in [
                None,
                Some(ObjectStatus::Created),
                Some(ObjectStatus::Uploaded),
            ] {
                if let Some(object_status) = object {
                    flow.seed_object(scope, content.id, object_status, b"bytes")
                        .await;
                }
                let opened = flow.service.open_content(scope, content.id).await.unwrap();
                assert_eq!(opened.content, content, "打开时不判状态");
                let download = flow.service.download_opened(&opened).await;
                let preview_url = flow.service.preview_url_opened(&opened).await;
                let download_url = flow.service.download_url_opened(&opened).await;
                let [by_id, _, by_id_preview_url, by_id_download_url] =
                    flow.read_kinds(scope, content.id).await;
                assert_eq!(
                    [kind(&download), kind(&preview_url), kind(&download_url)],
                    [by_id, by_id_preview_url, by_id_download_url],
                    "{status} / {object:?}"
                );
                if by_id == "Ok" {
                    assert_eq!(&download.unwrap()[..], b"bytes");
                    let by_id = flow.service.preview_url(scope, content.id).await;
                    assert_eq!(preview_url.unwrap(), by_id.unwrap());
                    let by_id = flow.service.download_url(scope, content.id).await;
                    assert_eq!(download_url.unwrap(), by_id.unwrap());
                }

                let bare = flow
                    .service
                    .open_content_without_metadata(scope, content.id);
                let bare = bare.await.unwrap();
                assert_eq!(bare.content, content);
                let download = flow.service.download_opened(&bare).await;
                let preview_url = flow.service.preview_url_opened(&bare).await;
                let download_url = flow.service.download_url_opened(&bare).await;
                let expected = match by_id_download_url {
                    "Ok" => "Internal",
                    other => other,
                };
                assert_eq!(
                    [kind(&download), kind(&preview_url), kind(&download_url)],
                    [by_id, by_id_preview_url, expected],
                    "不带元数据:{status} / {object:?}"
                );
            }
        }
    }

    // 打开的是那一刻的快照:之后内容被软删,手里这份照样能签地址、取字节
    let scope = tenant();
    let content = flow.seed_content(scope, ContentStatus::Uploaded).await;
    flow.seed_object(scope, content.id, ObjectStatus::Uploaded, b"bytes")
        .await;
    let opened = flow.service.open_content(scope, content.id).await.unwrap();
    flow.service
        .delete_content(scope, content.id, None)
        .await
        .unwrap();
    assert_eq!(kind(&flow.service.download_opened(&opened).await), "Ok");
    let reopened = flow.service.open_content(scope, content.id).await;
    assert_eq!(kind(&reopened), "NotFound");
}

/// 批量读:空集、查不到的、别的作用域的、重复的 id、上千个 id。
async fn batch_reads(flow: &Flow) {
    flow.reset();
    let (scope, other) = (tenant(), tenant());
    let mut ids = Vec::new();
    for _ in 0..3 {
        let content = flow.seed_content(scope, ContentStatus::Created).await;
        flow.contents
            .set_metadata(scope, ContentMetadata::new(content.id, T1))
            .await
            .unwrap();
        ids.push(content.id);
    }
    let foreign = flow.seed_content(other, ContentStatus::Created).await.id;
    let deleted = flow.seed_content(scope, ContentStatus::Created).await.id;
    flow.contents
        .set_metadata(scope, ContentMetadata::new(deleted, T1))
        .await
        .unwrap();
    flow.contents
        .soft_delete(scope, deleted, T2, None)
        .await
        .unwrap();

    assert!(flow.contents.get_many(scope, &[]).await.unwrap().is_empty());
    let none = flow.contents.get_metadata_many(scope, &[]).await;
    assert!(none.unwrap().is_empty());
    let nil = ContentScope::Tenant(Uuid::nil());
    assert_eq!(
        kind(&flow.contents.get_many(nil, &[]).await),
        "InvalidInput"
    );
    assert_eq!(
        kind(&flow.contents.get_metadata_many(nil, &[]).await),
        "InvalidInput"
    );

    // 上千个 id 里混着别的作用域的、已软删的、不存在的
    let mut wanted = ids.clone();
    wanted.extend([foreign, deleted]);
    wanted.extend((0..1000).map(|_| Uuid::now_v7()));
    let mut got: Vec<Uuid> = flow
        .contents
        .get_many(scope, &wanted)
        .await
        .unwrap()
        .iter()
        .map(|content| content.id)
        .collect();
    got.sort();
    assert_eq!(got, ids, "只回本作用域的存活内容");
    let metadata = flow.contents.get_metadata_many(scope, &wanted).await;
    let mut got: Vec<Uuid> = metadata.unwrap().into_keys().collect();
    got.sort();
    let mut with_deleted = ids.clone();
    with_deleted.push(deleted);
    assert_eq!(got, with_deleted, "元数据按 id 读,不看内容是否软删");

    // 元数据批量读:重复的 id 只占一项
    let repeated = [ids[0], ids[0], ids[1]];
    let metadata = flow.contents.get_metadata_many(scope, &repeated).await;
    assert_eq!(metadata.unwrap().len(), 2);
}

/// 列表:空、一条、几十条;按建序倒排,只含本人的存活内容。
async fn list_order_and_bounds(flow: &Flow) {
    flow.reset();
    let (scope, owner) = (tenant(), Uuid::now_v7());
    assert!(
        flow.service
            .list_content(scope, owner)
            .await
            .unwrap()
            .is_empty()
    );
    let mut created = Vec::new();
    for index in 0..30 {
        let mut input = CreateContentInput::new(owner);
        input.name = Some(format!("n{index}"));
        let content = flow
            .service
            .create_content(scope, input, None)
            .await
            .unwrap();
        created.insert(0, content);
        // 别人的、别的作用域里同一个人的,都不该混进来
        for (scope, owner) in [(scope, Uuid::now_v7()), (tenant(), owner)] {
            let input = CreateContentInput::new(owner);
            flow.service
                .create_content(scope, input, None)
                .await
                .unwrap();
        }
        if index == 0 {
            let listed = flow.service.list_content(scope, owner).await.unwrap();
            assert_eq!(listed, created);
        }
    }
    let gone = created.remove(7);
    flow.service
        .delete_content(scope, gone.id, None)
        .await
        .unwrap();
    let listed = flow.service.list_content(scope, owner).await.unwrap();
    assert_eq!(listed, created, "倒序、不分页、不含已软删的");
}

// ───── 编辑 ─────

/// 改内容:只动四个可编辑字段和 `updated_at`;看不见的 / 已软删的 → `NotFound`,不留痕迹。
async fn update_content(flow: &Flow) {
    let scope = tenant();
    flow.reset();
    let uploaded = flow
        .service
        .upload_content(scope, full_upload(Uuid::now_v7(), b"x"), None)
        .await
        .unwrap()
        .content;
    let input = UpdateContentInput {
        owner_type: Some("team".to_owned()),
        name: Some("renamed".to_owned()),
        description: None,
        document_type: Some("md".to_owned()),
    };
    for (invisible, id) in [
        (tenant(), uploaded.id),
        (ContentScope::Personal, uploaded.id),
        (scope, Uuid::now_v7()),
    ] {
        let result = flow
            .service
            .update_content(invisible, id, input.clone(), None)
            .await;
        assert_eq!(kind(&result), "NotFound");
    }
    let nil = ContentScope::Tenant(Uuid::nil());
    let result = flow
        .service
        .update_content(nil, uploaded.id, input.clone(), None)
        .await;
    assert_eq!(kind(&result), "InvalidInput");
    assert_eq!(
        flow.contents.get(scope, uploaded.id).await.unwrap(),
        uploaded
    );

    flow.clock.set(T2);
    let updated = flow
        .service
        .update_content(scope, uploaded.id, input, Some("bob"))
        .await
        .unwrap();
    let mut expected = uploaded.clone();
    expected.owner_type = Some("team".to_owned());
    expected.name = Some("renamed".to_owned());
    expected.description = None;
    expected.document_type = Some("md".to_owned());
    expected.updated_at = T2;
    assert_eq!(updated, expected);
    assert_eq!(
        flow.contents.get(scope, uploaded.id).await.unwrap(),
        expected
    );

    // 仓储的 update 只认 id 和四个可编辑字段:别的字段给什么都不落库
    let mut scribbled = Content::new(uploaded.id, scope, NewContent::new(Uuid::nil(), T4));
    scribbled.name = Some("again".to_owned());
    scribbled.status = ContentStatus::Failed;
    scribbled.derivation_type = Some("derived".to_owned());
    let updated = flow
        .contents
        .update(scope, &scribbled, T3, None)
        .await
        .unwrap();
    expected.owner_type = None;
    expected.name = Some("again".to_owned());
    expected.document_type = None;
    expected.updated_at = T3;
    assert_eq!(updated, expected);

    flow.service
        .delete_content(scope, uploaded.id, None)
        .await
        .unwrap();
    let result = flow
        .service
        .update_content(scope, uploaded.id, UpdateContentInput::default(), None)
        .await;
    assert_eq!(kind(&result), "NotFound", "已软删");
}

/// 写内容元数据:整份替换、保留首次的 `created_at`;看不见的 / 已软删的内容 → `NotFound`,不写任何行。
async fn set_content_metadata(flow: &Flow) {
    let scope = tenant();
    flow.reset();
    let content = flow.seed_content(scope, ContentStatus::Created).await;
    let mut input = SetContentMetadataInput::new(content.id);
    input.tags = vec!["t".to_owned()];
    input.file_size = Some(9);
    input.file_name = Some("f".to_owned());
    input.mime_type = Some("text/plain".to_owned());
    input.checksum = Some("c".to_owned());
    input.checksum_algorithm = Some("sha256".to_owned());
    input.metadata = json!({"a": [1, {"b": null}]});
    for invisible in [tenant(), ContentScope::Personal] {
        let result = flow
            .service
            .set_content_metadata(invisible, input.clone())
            .await;
        assert_eq!(kind(&result), "NotFound");
    }
    let nil = ContentScope::Tenant(Uuid::nil());
    let result = flow.service.set_content_metadata(nil, input.clone()).await;
    assert_eq!(kind(&result), "InvalidInput");
    let missing = SetContentMetadataInput::new(Uuid::now_v7());
    let result = flow.service.set_content_metadata(scope, missing).await;
    assert_eq!(kind(&result), "NotFound");
    let read = flow.service.get_content_metadata(scope, content.id).await;
    assert_eq!(kind(&read), "NotFound", "越权的写没有落下任何行");

    flow.service
        .set_content_metadata(scope, input)
        .await
        .unwrap();
    let mut expected = ContentMetadata::new(content.id, T1);
    expected.tags = vec!["t".to_owned()];
    expected.file_size = Some(9);
    expected.file_name = Some("f".to_owned());
    expected.mime_type = Some("text/plain".to_owned());
    expected.checksum = Some("c".to_owned());
    expected.checksum_algorithm = Some("sha256".to_owned());
    expected.metadata = json!({"a": [1, {"b": null}]});
    let read = flow.service.get_content_metadata(scope, content.id).await;
    assert_eq!(read.unwrap(), expected);
    assert_eq!(
        flow.contents.get(scope, content.id).await.unwrap(),
        content,
        "写元数据不动内容行"
    );

    // 整份替换:没给的字段清空
    flow.clock.set(T2);
    flow.service
        .set_content_metadata(scope, SetContentMetadataInput::new(content.id))
        .await
        .unwrap();
    let mut replaced = ContentMetadata::new(content.id, T1);
    replaced.updated_at = T2;
    let read = flow.service.get_content_metadata(scope, content.id).await;
    assert_eq!(read.unwrap(), replaced);

    // 内容软删后:写 → NotFound;读仍读得到原来那份(元数据没有软删标记)
    flow.service
        .delete_content(scope, content.id, None)
        .await
        .unwrap();
    let result = flow
        .service
        .set_content_metadata(scope, SetContentMetadataInput::new(content.id))
        .await;
    assert_eq!(kind(&result), "NotFound");
    let read = flow.service.get_content_metadata(scope, content.id).await;
    assert_eq!(read.unwrap(), replaced);
}

// ───── 并发 ─────

/// 八个并发上传抢同一个显式 key:只有一个成功,其余 `Conflict`;存活对象只有一个。
async fn concurrent_uploads_of_one_key(flow: &Flow) {
    flow.reset();
    let (scope, owner) = (tenant(), Uuid::now_v7());
    let key = scoped_key(scope, owner);
    let uploads: Vec<_> = (0..8)
        .map(|_| {
            let service = flow.service.clone();
            let mut input = full_upload(owner, b"race");
            input.object_key = Some(key.clone());
            tokio::spawn(async move { service.upload_content(scope, input, None).await })
        })
        .collect();
    let mut winners = Vec::new();
    for upload in uploads {
        match upload.await.unwrap() {
            Ok(outcome) => winners.push(outcome),
            Err(error) => assert_eq!(kind(&Err::<(), _>(error)), "Conflict"),
        }
    }
    assert_eq!(winners.len(), 1, "同一个 key 只有一个上传成功");
    let object = flow.objects.get_by_location(scope, &location(&key)).await;
    assert_eq!(object.unwrap(), winners[0].object);
    let listed = flow.service.list_content(scope, owner).await.unwrap();
    assert_eq!(listed.len(), 8, "没抢到的各留下一条 created 内容");
    let uploaded = listed
        .iter()
        .filter(|content| content.status == ContentStatus::Uploaded);
    assert_eq!(uploaded.count(), 1);
}

/// 互不相干的并发上传各自成功;同一条内容并发销账都成功,结果和销一次一样。
async fn concurrent_uploads_and_confirms(flow: &Flow) {
    flow.reset();
    let (scope, owner) = (tenant(), Uuid::now_v7());
    let uploads: Vec<_> = (0..12)
        .map(|_| {
            let service = flow.service.clone();
            let input = full_upload(owner, b"many");
            tokio::spawn(async move { service.upload_content(scope, input, None).await })
        })
        .collect();
    let mut ids = Vec::new();
    for upload in uploads {
        ids.push(upload.await.unwrap().unwrap().content.id);
    }
    ids.sort();
    ids.reverse();
    let listed: Vec<Uuid> = flow
        .service
        .list_content(scope, owner)
        .await
        .unwrap()
        .iter()
        .map(|content| content.id)
        .collect();
    assert_eq!(listed, ids);

    let prepared = flow
        .service
        .prepare_upload(scope, full_prepare(owner), None)
        .await
        .unwrap();
    flow.put_bytes(&prepared.object.object_key, b"confirm")
        .await;
    let id = prepared.content.id;
    let confirms: Vec<_> = (0..8)
        .map(|_| {
            let service = flow.service.clone();
            tokio::spawn(async move { service.confirm_upload(scope, id, None).await })
        })
        .collect();
    for confirm in confirms {
        assert_eq!(
            confirm.await.unwrap().unwrap().status,
            ContentStatus::Uploaded
        );
    }
    let snapshot = flow.snapshot(scope, id).await;
    assert_eq!(snapshot.metadata.unwrap().file_size, Some(7));
    assert_eq!(snapshot.objects.len(), 1);
    assert_eq!(snapshot.objects[0].0.status, ObjectStatus::Uploaded);
    let object_metadata = snapshot.objects[0].1.as_ref().unwrap();
    assert_eq!(object_metadata.size_bytes, Some(7));
}

/// 每条契约生成两个入口:`memory::<名字>`(默认 `cargo test` 就跑)和 `pg::<名字>`(`just test-pg`)。
macro_rules! contract_entries {
    ($($contract:ident),+ $(,)?) => {
        mod memory {
            use std::sync::Arc;

            use content::{InMemoryContentRepo, InMemoryObjectRepo};

            use super::Flow;

            $(
                #[tokio::test]
                async fn $contract() {
                    let flow = Flow::new(
                        Arc::new(InMemoryContentRepo::new()),
                        Arc::new(InMemoryObjectRepo::new()),
                    );
                    super::$contract(&flow).await;
                }
            )+
        }

        #[cfg(feature = "pg-conformance")]
        mod pg {
            use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

            use super::pg_only::pg_flow;

            $(
                #[sqlx::test(migrations = false)]
                async fn $contract(opts: PgPoolOptions, conn: PgConnectOptions) {
                    let (flow, _pools) = pg_flow(opts, conn).await;
                    super::$contract(&flow).await;
                }
            )+
        }
    };
}

contract_entries!(
    one_step_upload,
    one_step_upload_falls_back_to_declared_metadata,
    one_step_upload_store_failure_leaves_created_rows,
    duplicate_object_key_is_conflict,
    soft_delete_during_upload_is_not_found,
    two_step_upload,
    confirm_upload_starting_points,
    prepare_upload_presign_failure_keeps_rows,
    read_guard_order,
    reads_use_first_uploaded_object,
    metadata_in_reads,
    opened_methods_match_by_id_methods,
    batch_reads,
    list_order_and_bounds,
    update_content,
    set_content_metadata,
    concurrent_uploads_of_one_key,
    concurrent_uploads_and_confirms,
);

/// 只有真数据库才会出的情况。
#[cfg(feature = "pg-conformance")]
mod pg_only {
    use std::sync::Arc;

    use content::{
        ContentScope, ContentStatus, ObjectStatus, PgContentRepo, PgObjectRepo, UpdateContentInput,
    };
    use serde_json::json;
    use sqlx::AssertSqlSafe;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use uuid::Uuid;

    use super::{
        Flow, Snapshot, StoreScript, T2, T3, full_content, full_prepare, full_upload, kind, stored,
    };
    use crate::pg::{Pools, bootstrap, set_tenant};
    use crate::tenant;

    /// 干净的临时库 + 建在运行时账号(RLS 生效)上的 [`Flow`]。
    pub(super) async fn pg_flow(opts: PgPoolOptions, conn: PgConnectOptions) -> (Flow, Pools) {
        let pools = bootstrap(opts, conn).await;
        let flow = Flow::new(
            Arc::new(PgContentRepo::new(pools.rt.clone())),
            Arc::new(PgObjectRepo::new(pools.rt.clone())),
        );
        (flow, pools)
    }

    /// 在 `scope` 的租户上下文里直接跑一条 SQL(`$1` 绑 `id`)。
    async fn execute(pools: &Pools, scope: ContentScope, sql: &str, id: Uuid) {
        let mut tx = pools.rt.begin().await.unwrap();
        set_tenant(&mut tx, scope.tenant_id().expect("只用于租户作用域")).await;
        let done = sqlx::query(AssertSqlSafe(sql.to_owned()))
            .bind(id)
            .execute(&mut *tx)
            .await
            .unwrap();
        assert_eq!(done.rows_affected(), 1, "{sql}");
        tx.commit().await.unwrap();
    }

    /// 某表某行的审计列 (created_by, updated_by)。
    async fn audit(
        pools: &Pools,
        scope: ContentScope,
        table: &str,
        id: Uuid,
    ) -> (Option<String>, Option<String>) {
        let mut tx = pools.rt.begin().await.unwrap();
        set_tenant(&mut tx, scope.tenant_id().expect("只用于租户作用域")).await;
        let sql = format!("select created_by, updated_by from {table} where id = $1");
        let row = sqlx::query_as(AssertSqlSafe(sql))
            .bind(id)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        tx.rollback().await.unwrap();
        row
    }

    fn by(created: Option<&str>, updated: Option<&str>) -> (Option<String>, Option<String>) {
        (created.map(str::to_owned), updated.map(str::to_owned))
    }

    /// **元数据写不进去不影响上传成功**:库拒绝自由表单(jsonb 不收 `\u0000`)/ 拒绝存储给的 etag(text 不收 NUL)时,
    /// 只少那一份元数据,两行照样翻成 uploaded;另一份不受牵连。两步上传的销账同样。
    #[sqlx::test(migrations = false)]
    async fn metadata_write_failure_is_not_fatal(opts: PgPoolOptions, conn: PgConnectOptions) {
        let (flow, _pools) = pg_flow(opts, conn).await;
        let scope = tenant();
        let bad_etag = StoreScript {
            stored: Some(stored(5, Some("text/plain"), Some("e\0"))),
            ..StoreScript::default()
        };
        let bad_type = StoreScript {
            stored: Some(stored(5, Some("text/\0"), None)),
            ..StoreScript::default()
        };
        // (存储脚本, 自由表单, 内容元数据写得进吗, 对象元数据写得进吗)
        for (script, custom, content_metadata, object_metadata) in [
            (StoreScript::default(), json!({"k": "\0"}), false, true),
            (bad_etag.clone(), json!({}), true, false),
            (bad_type, json!({}), false, false),
        ] {
            flow.reset();
            flow.store.set_script(script);
            let mut input = full_upload(Uuid::now_v7(), b"hello");
            input.custom_metadata = Some(custom);
            let outcome = flow
                .service
                .upload_content(scope, input, None)
                .await
                .expect("元数据写失败不致命");
            assert_eq!(outcome.content.status, ContentStatus::Uploaded);
            assert_eq!(outcome.object.status, ObjectStatus::Uploaded);
            let snapshot = flow.snapshot(scope, outcome.content.id).await;
            assert_eq!(snapshot.content, Some(outcome.content));
            assert_eq!(snapshot.metadata.is_some(), content_metadata);
            assert_eq!(snapshot.objects.len(), 1);
            assert_eq!(snapshot.objects[0].0, outcome.object);
            assert_eq!(snapshot.objects[0].1.is_some(), object_metadata);
        }

        flow.reset();
        let prepared = flow
            .service
            .prepare_upload(scope, full_prepare(Uuid::now_v7()), None)
            .await
            .unwrap();
        flow.put_bytes(&prepared.object.object_key, b"hello").await;
        flow.store.set_script(bad_etag);
        flow.clock.set(T2);
        let confirmed = flow
            .service
            .confirm_upload(scope, prepared.content.id, None)
            .await
            .expect("元数据写失败不致命");
        assert_eq!(confirmed.status, ContentStatus::Uploaded);
        let snapshot = flow.snapshot(scope, prepared.content.id).await;
        assert_eq!(snapshot.metadata.unwrap().file_size, Some(5));
        assert_eq!(snapshot.objects[0].0.status, ObjectStatus::Uploaded);
        assert_eq!(snapshot.objects[0].1, None);
    }

    /// 库拒绝某一行时(text 不收 NUL)报 `Internal`,留下的是它前面已经建好的行。
    #[sqlx::test(migrations = false)]
    async fn rejected_row_keeps_earlier_rows(opts: PgPoolOptions, conn: PgConnectOptions) {
        let (flow, _pools) = pg_flow(opts, conn).await;
        let scope = tenant();
        flow.reset();
        // 内容行就建不成:什么都不留
        let owner = Uuid::now_v7();
        let mut input = full_upload(owner, b"x");
        input.name = Some("a\0b".to_owned());
        let result = flow.service.upload_content(scope, input, None).await;
        assert_eq!(kind(&result), "Internal");
        let listed = flow.service.list_content(scope, owner).await.unwrap();
        assert!(listed.is_empty());

        // 对象行建不成(文件名只进对象行):留下内容行
        let mut upload = full_upload(owner, b"x");
        upload.file_name = Some("a\0b".to_owned());
        let result = flow.service.upload_content(scope, upload, None).await;
        assert_eq!(kind(&result), "Internal");
        let mut prepare = full_prepare(owner);
        prepare.file_name = Some("a\0b".to_owned());
        let result = flow.service.prepare_upload(scope, prepare, None).await;
        assert_eq!(kind(&result), "Internal");
        assert!(flow.store.take_calls().is_empty(), "行没建齐就不碰存储");
        let listed = flow.service.list_content(scope, owner).await.unwrap();
        assert_eq!(listed.len(), 2);
        for orphan in &listed {
            let expected = Snapshot {
                content: Some(full_content(
                    orphan.id,
                    scope,
                    owner,
                    ContentStatus::Created,
                )),
                metadata: None,
                objects: Vec::new(),
            };
            assert_eq!(flow.snapshot(scope, orphan.id).await, expected);
        }

        // 开账时声明的元数据写不进去是致命的(和销账不同):内容、对象两行留下
        let owner = Uuid::now_v7();
        let mut prepare = full_prepare(owner);
        prepare.custom_metadata = Some(json!({"k": "\0"}));
        let result = flow.service.prepare_upload(scope, prepare, None).await;
        assert_eq!(kind(&result), "Internal");
        assert!(flow.store.take_calls().is_empty());
        let listed = flow.service.list_content(scope, owner).await.unwrap();
        assert_eq!(listed.len(), 1);
        let snapshot = flow.snapshot(scope, listed[0].id).await;
        assert_eq!(snapshot.metadata, None);
        assert_eq!(snapshot.objects.len(), 1);
        assert_eq!(snapshot.objects[0].0.status, ObjectStatus::Created);
    }

    /// 库里有认不出的状态(更新的版本写的 / 手工改的)→ `InvalidStatus`,排在哪个判断之后也不许变:
    /// 内容行认不出 → 一读就报;对象行认不出 → 看不见、状态不允许都先报,之后才轮到它。
    #[sqlx::test(migrations = false)]
    async fn unknown_status_error_order(opts: PgPoolOptions, conn: PgConnectOptions) {
        let (flow, pools) = pg_flow(opts, conn).await;
        let (scope, other) = (tenant(), tenant());
        flow.reset();
        let weird_object = "update object set status = 'quarantined' where content_id = $1";
        let weird_content = "update content set status = 'quarantined' where id = $1";

        let created = flow.seed_content(scope, ContentStatus::Created).await;
        flow.seed_object(scope, created.id, ObjectStatus::Created, b"x")
            .await;
        execute(&pools, scope, weird_object, created.id).await;
        assert_eq!(flow.read_kinds(scope, created.id).await, ["NotReady"; 4]);
        let confirm = flow.service.confirm_upload(scope, created.id, None).await;
        assert_eq!(kind(&confirm), "InvalidStatus");

        let uploaded = flow.seed_content(scope, ContentStatus::Uploaded).await;
        flow.seed_object(scope, uploaded.id, ObjectStatus::Created, b"x")
            .await;
        execute(&pools, scope, weird_object, uploaded.id).await;
        flow.seed_object(scope, uploaded.id, ObjectStatus::Uploaded, b"x")
            .await;
        assert_eq!(
            flow.read_kinds(scope, uploaded.id).await,
            ["InvalidStatus"; 4],
            "有一行对象认不出就报,哪怕另有已上传的对象"
        );
        assert_eq!(flow.read_kinds(other, uploaded.id).await, ["NotFound"; 4]);
        let objects = flow.service.get_objects(scope, uploaded.id).await;
        assert_eq!(kind(&objects), "InvalidStatus");
        let content = flow.service.get_content(scope, uploaded.id).await;
        assert_eq!(content.unwrap(), uploaded);
        let confirm = flow.service.confirm_upload(scope, uploaded.id, None).await;
        assert_eq!(confirm.unwrap(), uploaded, "已销账的直接返回,不看对象");

        execute(&pools, scope, weird_content, uploaded.id).await;
        assert_eq!(
            flow.read_kinds(scope, uploaded.id).await,
            ["InvalidStatus"; 4]
        );
        assert_eq!(flow.read_kinds(other, uploaded.id).await, ["NotFound"; 4]);
        // 改内容:报错,且没有改成
        flow.clock.set(T3);
        let renamed = UpdateContentInput {
            name: Some("renamed".to_owned()),
            ..UpdateContentInput::default()
        };
        let result = flow
            .service
            .update_content(scope, uploaded.id, renamed, None)
            .await;
        assert_eq!(kind(&result), "InvalidStatus");
        let restore =
            "update content set status = 'uploaded', updated_at = updated_at where id = $1";
        execute(&pools, scope, restore, uploaded.id).await;
        let content = flow.service.get_content(scope, uploaded.id).await.unwrap();
        assert_eq!(content.name, uploaded.name, "报错的更新不能落库");
    }

    /// 元数据那一行解不出来(手工改库才会有:标签里有 NULL、数字超出范围)→ **只有用到元数据的地方**报 `Internal`:
    /// 销账、列对象、取字节、签预览地址照常;签下载地址(要文件名)、带元数据的预览、读元数据才报错,而且排在「还没传完」之后。
    #[sqlx::test(migrations = false)]
    async fn undecodable_metadata_fails_only_where_it_is_used(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        let (flow, pools) = pg_flow(opts, conn).await;
        let scope = tenant();
        for broken in [
            "update content_metadata set tags = '{a,NULL}' where content_id = $1",
            "update content_metadata set metadata = '{\"n\": 1e400}' where content_id = $1",
        ] {
            flow.reset();
            let prepared = flow
                .service
                .prepare_upload(scope, full_prepare(Uuid::now_v7()), None)
                .await
                .unwrap();
            let id = prepared.content.id;
            execute(&pools, scope, broken, id).await;
            assert_eq!(flow.read_kinds(scope, id).await, ["NotReady"; 4]);

            flow.put_bytes(&prepared.object.object_key, b"bytes").await;
            for attempt in ["销账", "重复销账"] {
                let confirmed = flow.service.confirm_upload(scope, id, None).await;
                let status = confirmed.map(|content| content.status);
                assert_eq!(status.expect(attempt), ContentStatus::Uploaded);
            }
            let objects = flow.service.get_objects(scope, id).await.unwrap();
            assert_eq!(objects.len(), 1);
            assert_eq!(objects[0].status, ObjectStatus::Uploaded);
            // 取字节、带元数据的预览、签预览地址、签下载地址
            assert_eq!(
                flow.read_kinds(scope, id).await,
                ["Ok", "Internal", "Ok", "Internal"],
                "{broken}"
            );
            let metadata = flow.service.get_content_metadata(scope, id).await;
            assert_eq!(kind(&metadata), "Internal");
        }
    }

    /// 审计列:建行记两列,之后每次写只换 `updated_by`;不带审计主体 → NULL。
    #[sqlx::test(migrations = false)]
    async fn audit_columns(opts: PgPoolOptions, conn: PgConnectOptions) {
        let (flow, pools) = pg_flow(opts, conn).await;
        let scope = tenant();
        flow.reset();
        for actor in [Some("alice"), None] {
            let outcome = flow
                .service
                .upload_content(scope, full_upload(Uuid::now_v7(), b"x"), actor)
                .await
                .unwrap();
            for (table, id) in [
                ("content", outcome.content.id),
                ("object", outcome.object.id),
            ] {
                assert_eq!(audit(&pools, scope, table, id).await, by(actor, actor));
            }
        }
        for confirmer in [Some("bob"), None] {
            let prepared = flow
                .service
                .prepare_upload(scope, full_prepare(Uuid::now_v7()), Some("alice"))
                .await
                .unwrap();
            let rows = [
                ("content", prepared.content.id),
                ("object", prepared.object.id),
            ];
            for (table, id) in rows {
                let expected = by(Some("alice"), Some("alice"));
                assert_eq!(audit(&pools, scope, table, id).await, expected);
            }
            flow.put_bytes(&prepared.object.object_key, b"x").await;
            flow.service
                .confirm_upload(scope, prepared.content.id, confirmer)
                .await
                .unwrap();
            for (table, id) in rows {
                let expected = by(Some("alice"), confirmer);
                assert_eq!(audit(&pools, scope, table, id).await, expected);
            }
            flow.service
                .update_content(
                    scope,
                    prepared.content.id,
                    UpdateContentInput::default(),
                    Some("carol"),
                )
                .await
                .unwrap();
            assert_eq!(
                audit(&pools, scope, "content", prepared.content.id).await,
                by(Some("alice"), Some("carol"))
            );
        }
    }
}
