//! content repo 契约一致性:**同一批断言对内存与 PG 的两个 repo 各跑一遍**,钉死行为 parity。
//! 覆盖 content(create/get/get_many/update/set_status/soft_delete/list/metadata upsert)与
//! object(create/get/list_by_content/get_by_location/(backend,key) Conflict/soft_delete/metadata upsert),
//! 以及**作用域隔离**(`ContentScope::Tenant` / `ContentScope::Personal`):跨租户取单条 → NotFound、
//! 列表只回当前租户、个人内容与租户内容互不可见、nil 租户被拒、新对象 key 带作用域前缀。
//! "内存绿不保证 PG 绿"的漂移,全靠这套契约抓。
//!
//! 服务层各条流程(上传 / 两步上传 / 读取 / 编辑)的对外结果另放在 `content_repo_conformance/service_flow.rs`,同样两边各跑一遍。
//!
//! 时间戳由调用方传入、仓储按传入值落库:`timestamps_follow_input_contract` 用截到微秒(PG timestamptz 精度)的
//! 固定时刻断言读回的绝对值;其余契约传 `now()`,只断言顺序 / 相对 / 可见性。
//! 内存入口:默认 `cargo test` 就跑(零 DB)。PG 入口:`just test-pg`(需 DATABASE_URL 连 content role + 跑着的 pg)。
//! PG 侧仓储用**非 owner、NOBYPASSRLS** 的测试运行时账号(`content_rt`)连,RLS 真的生效(见 `pg` 模块)。

use std::sync::Arc;

use bytes::Bytes;
use content::{
    Content, ContentError, ContentMetadata, ContentRepo, ContentScope, ContentService,
    ContentStatus, DEFAULT_TENANT_ID, InMemoryObjectStore, NewContent, NewContentMetadata,
    NewObject, NewUpload, Object, ObjectLocation, ObjectMetadata, ObjectRepo, ObjectStatus,
    PrepareUploadInput, UploadContentInput, UploadRows, UploadSettlement,
};
use time::OffsetDateTime;
use time::macros::datetime;
use uuid::Uuid;

#[path = "content_repo_conformance/service_flow.rs"]
mod service_flow;

/// 随机租户作用域(非 nil,构造必过)。
fn tenant() -> ContentScope {
    ContentScope::try_new_tenant(Uuid::now_v7()).expect("非 nil 租户")
}

/// 不关心绝对值时传给仓储的时刻(建行 / 改 / 置状态 / 软删)。
fn now() -> OffsetDateTime {
    OffsetDateTime::now_utc()
}

fn new_content(owner: Uuid, name: &str) -> NewContent {
    let mut content = NewContent::new(owner, now());
    content.name = Some(name.to_owned());
    content
}

/// `memory` 后端里的 `key`。
fn location(key: &str) -> ObjectLocation {
    ObjectLocation {
        storage_backend_name: "memory".to_owned(),
        object_key: key.to_owned(),
    }
}

fn new_object(content_id: Uuid, key: &str) -> NewObject {
    NewObject::new(content_id, location(key), now())
}

fn content_metadata(content_id: Uuid, size: i64) -> ContentMetadata {
    let mut metadata = ContentMetadata::new(content_id, now());
    metadata.file_size = Some(size);
    metadata
}

fn object_metadata(object_id: Uuid, size: i64) -> ObjectMetadata {
    let mut metadata = ObjectMetadata::new(object_id, now());
    metadata.size_bytes = Some(size);
    metadata
}

fn is_not_found<T>(r: Result<T, ContentError>) -> bool {
    matches!(r, Err(ContentError::NotFound))
}

/// 契约唯一真相源。两个 repo 协作(content → object),内存与 PG 都调它。
/// PG 有 FK(object/content_metadata → content、object_metadata → object),故必须先建 content 再建 object/元数据。
async fn content_repo_contract(contents: &impl ContentRepo, objects: &impl ObjectRepo) {
    let scope = tenant();
    let owner = Uuid::now_v7();

    // ── content:create(by 审计透传)+ get 往返 ──
    let mut first = new_content(owner, "doc");
    first.owner_type = Some("user".into());
    first.description = Some("d".into());
    first.document_type = Some("pdf".into());
    first.derivation_type = Some("original".into());
    let c = contents.create(scope, first, Some("sys")).await.unwrap();
    assert_eq!(c.status, ContentStatus::Created);
    let got = contents.get(scope, c.id).await.unwrap();
    assert_eq!(got.name.as_deref(), Some("doc"));
    assert_eq!(got.tenant_id, scope.tenant_id());
    assert_eq!(got.derivation_type.as_deref(), Some("original"));

    assert!(
        is_not_found(contents.get(scope, Uuid::now_v7()).await),
        "get 不存在 → NotFound"
    );

    // ── 第二条 content + get_many(命中 / 缺席 / 空集)──
    // 审计 by=None 也可建
    let c2 = contents
        .create(scope, new_content(owner, "two"), None)
        .await
        .unwrap();
    assert_eq!(
        contents
            .get_many(scope, &[c.id, c2.id])
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        contents
            .get_many(scope, &[c.id, Uuid::now_v7()])
            .await
            .unwrap()
            .len(),
        1,
        "不存在的 id 缺席"
    );
    assert!(
        contents.get_many(scope, &[]).await.unwrap().is_empty(),
        "空集 → 空"
    );

    // ── list(scope, owner):2 条,id desc(c2 较新 → 居首)──
    let listed = contents.list(scope, owner).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].id, c2.id, "v7 单列全序,desc → 最新在前");
    assert!(
        contents
            .list(scope, Uuid::now_v7())
            .await
            .unwrap()
            .is_empty(),
        "不同 owner 隔离"
    );

    // ── update(PUT 全量替换可编辑字段)──
    let mut updated = got.clone();
    updated.name = Some("doc2".into());
    updated.description = None;
    let u = contents
        .update(scope, &updated, now(), Some("sys"))
        .await
        .unwrap();
    assert_eq!(u.name.as_deref(), Some("doc2"));
    assert_eq!(u.description, None);

    // ── content_metadata upsert 幂等(二次 set 覆盖,后者胜)──
    let mut v1 = content_metadata(c.id, 10);
    v1.tags = vec!["x".into()];
    v1.file_name = Some("f".into());
    v1.mime_type = Some("text/plain".into());
    v1.metadata = serde_json::json!({"k": "v"});
    contents.set_metadata(scope, v1).await.unwrap();
    let mut v2 = content_metadata(c.id, 20);
    v2.tags = vec!["y".into(), "z".into()];
    v2.file_name = Some("f2".into());
    v2.metadata = serde_json::json!({"k": "v2"});
    contents.set_metadata(scope, v2).await.unwrap();
    let m = contents.get_metadata(scope, c.id).await.unwrap();
    assert_eq!(m.file_size, Some(20), "二次 set 覆盖");
    assert_eq!(m.tags, vec!["y".to_string(), "z".to_string()]);
    assert_eq!(m.mime_type, None);
    assert_eq!(m.metadata, serde_json::json!({"k": "v2"}));
    assert!(
        is_not_found(contents.get_metadata(scope, c2.id).await),
        "无元数据的内容 → NotFound"
    );
    assert!(
        is_not_found(
            contents
                .set_metadata(scope, content_metadata(Uuid::now_v7(), 1))
                .await
        ),
        "给不存在的内容写元数据 → NotFound(先验父行在本作用域存活)"
    );
    // get_metadata_many:命中 c、缺席 c2
    let mm = contents
        .get_metadata_many(scope, &[c.id, c2.id])
        .await
        .unwrap();
    assert_eq!(mm.len(), 1);
    assert!(mm.contains_key(&c.id));

    // ── object:create + get 往返 + version=1/Created ──
    let key_a = format!("{}/a", c.id);
    let key_b = format!("{}/b", c.id);
    let mut first_object = new_object(c.id, &key_a);
    first_object.file_name = Some("a".into());
    let o1 = objects
        .create(scope, first_object, Some("sys"))
        .await
        .unwrap();
    assert_eq!(o1.status, ObjectStatus::Created);
    assert_eq!(o1.version, 1);
    let o2 = objects
        .create(scope, new_object(c.id, &key_b), None)
        .await
        .unwrap();
    assert_eq!(objects.get(scope, o1.id).await.unwrap().object_key, key_a);
    assert!(is_not_found(objects.get(scope, Uuid::now_v7()).await));

    // ── (storage_backend_name, object_key) 存活唯一 → Conflict ──
    assert!(matches!(
        objects.create(scope, new_object(c.id, &key_a), None).await,
        Err(ContentError::Conflict(_))
    ));

    // ── list_by_content 排序(id asc = 建序:o1 先于 o2)──
    let objs = objects.list_by_content(scope, c.id).await.unwrap();
    assert_eq!(objs.len(), 2);
    assert_eq!(objs[0].id, o1.id);
    assert_eq!(objs[1].id, o2.id);

    // ── get_by_location(按 (backend, key) 复合唯一查)──
    assert_eq!(
        objects
            .get_by_location(scope, &location(&key_a))
            .await
            .unwrap()
            .id,
        o1.id
    );
    assert!(is_not_found(
        objects.get_by_location(scope, &location("nope")).await
    ));

    // ── set_status object → Uploaded ──
    objects
        .set_status(scope, o1.id, ObjectStatus::Uploaded, now(), Some("sys"))
        .await
        .unwrap();
    assert_eq!(
        objects.get(scope, o1.id).await.unwrap().status,
        ObjectStatus::Uploaded
    );

    // ── object_metadata upsert 幂等(后者胜)──
    let mut ov1 = object_metadata(o1.id, 5);
    ov1.mime_type = Some("text/plain".into());
    ov1.etag = Some("e1".into());
    objects.set_metadata(scope, ov1).await.unwrap();
    let mut ov2 = object_metadata(o1.id, 7);
    ov2.etag = Some("e2".into());
    ov2.metadata = serde_json::json!({"a": 1});
    objects.set_metadata(scope, ov2).await.unwrap();
    let om = objects.get_metadata(scope, o1.id).await.unwrap();
    assert_eq!(om.size_bytes, Some(7));
    assert_eq!(om.etag.as_deref(), Some("e2"));
    assert!(is_not_found(objects.get_metadata(scope, o2.id).await));
    assert!(
        is_not_found(
            objects
                .set_metadata(scope, object_metadata(Uuid::now_v7(), 1))
                .await
        ),
        "给不存在的对象写元数据 → NotFound"
    );

    // ── content set_status → Uploaded ──
    contents
        .set_status(scope, c.id, ContentStatus::Uploaded, now(), None)
        .await
        .unwrap();
    assert_eq!(
        contents.get(scope, c.id).await.unwrap().status,
        ContentStatus::Uploaded
    );

    // ── object soft_delete:get 消失 + (backend,key) 释放可复用 + 二次删 NotFound ──
    objects
        .soft_delete(scope, o1.id, now(), None)
        .await
        .unwrap();
    assert!(is_not_found(objects.get(scope, o1.id).await));
    let o3 = objects
        .create(scope, new_object(c.id, &key_a), None)
        .await
        .expect("软删后同 key 可复用(部分唯一索引 where deleted_at is null)");
    assert_ne!(o3.id, o1.id);
    assert!(
        is_not_found(objects.soft_delete(scope, o1.id, now(), None).await),
        "二次删 → NotFound"
    );

    // ── content soft_delete:get 消失 + get_many 过滤 + 二次删 NotFound ──
    contents
        .soft_delete(scope, c.id, now(), Some("sys"))
        .await
        .unwrap();
    assert!(is_not_found(contents.get(scope, c.id).await));
    assert_eq!(
        contents
            .get_many(scope, &[c.id, c2.id])
            .await
            .unwrap()
            .len(),
        1,
        "软删后只剩 c2"
    );
    assert!(
        is_not_found(contents.soft_delete(scope, c.id, now(), None).await),
        "二次删 → NotFound"
    );
}

/// 时间戳契约用的固定时刻(截到微秒:PG timestamptz 的精度,内存实现原样存)。
const T1: OffsetDateTime = datetime!(2030-01-02 03:04:05.123456 UTC);
const T2: OffsetDateTime = datetime!(2030-01-03 04:05:06.654321 UTC);
const T3: OffsetDateTime = datetime!(2030-01-04 05:06:07.000001 UTC);
const T4: OffsetDateTime = datetime!(2030-01-05 06:07:08.5 UTC);
const T5: OffsetDateTime = datetime!(2030-01-06 07:08:09.25 UTC);

/// [`timestamps_follow_input_contract`] 最后软删掉的两行:内存入口核对读不回,
/// PG 入口再用 SQL 核对 `deleted_at` / `updated_at`。
struct SoftDeleted {
    scope: ContentScope,
    content_id: Uuid,
    object_id: Uuid,
}

/// 时间戳契约:建 / 改 / 置状态 / 软删 / 写元数据都按传入的时刻落库,读回来就是传入值。
/// 元数据 upsert:第二次写保留第一次的 `created_at`、`updated_at` 换成新值。
/// 也覆盖「显式值恰好等于旧值」:用建行的同一个时刻翻状态,读回的仍是它(PG 触发器不得换成 `now()`)。
async fn timestamps_follow_input_contract(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
) -> SoftDeleted {
    let scope = tenant();
    let owner = Uuid::now_v7();
    let stamps = |content: &Content| (content.created_at, content.updated_at);

    // ── 建:返回值和读回都是 (T1, T1) ──
    let c = contents
        .create(scope, NewContent::new(owner, T1), None)
        .await
        .unwrap();
    assert_eq!(stamps(&c), (T1, T1), "content create 的返回值");
    let got = contents.get(scope, c.id).await.unwrap();
    assert_eq!(stamps(&got), (T1, T1), "content create 后读回");
    let key = format!("{}/stamped", c.id);
    let o = objects
        .create(scope, NewObject::new(c.id, location(&key), T1), None)
        .await
        .unwrap();
    assert_eq!(
        (o.created_at, o.updated_at),
        (T1, T1),
        "object create 的返回值"
    );
    let got_object = objects.get(scope, o.id).await.unwrap();
    assert_eq!(
        (got_object.created_at, got_object.updated_at),
        (T1, T1),
        "object create 后读回"
    );

    // ── 置状态,时刻 = 建行时刻(显式值 = 旧值)──
    contents
        .set_status(scope, c.id, ContentStatus::Uploaded, T1, None)
        .await
        .unwrap();
    objects
        .set_status(scope, o.id, ObjectStatus::Uploaded, T1, None)
        .await
        .unwrap();
    assert_eq!(
        stamps(&contents.get(scope, c.id).await.unwrap()),
        (T1, T1),
        "显式写入和旧值相同的 updated_at 也照写(不被换成 DB now())"
    );
    let got_object = objects.get(scope, o.id).await.unwrap();
    assert_eq!((got_object.created_at, got_object.updated_at), (T1, T1));

    // ── 改:updated_at = T2,created_at 不动 ──
    let mut renamed = got.clone();
    renamed.name = Some("stamped".into());
    let u = contents.update(scope, &renamed, T2, None).await.unwrap();
    assert_eq!(stamps(&u), (T1, T2), "update 的返回值");
    assert_eq!(stamps(&contents.get(scope, c.id).await.unwrap()), (T1, T2));

    // ── 置状态:updated_at = T3 ──
    contents
        .set_status(scope, c.id, ContentStatus::Processed, T3, None)
        .await
        .unwrap();
    assert_eq!(stamps(&contents.get(scope, c.id).await.unwrap()), (T1, T3));
    objects
        .set_status(scope, o.id, ObjectStatus::Failed, T3, None)
        .await
        .unwrap();
    let got_object = objects.get(scope, o.id).await.unwrap();
    assert_eq!((got_object.created_at, got_object.updated_at), (T1, T3));
    assert_eq!(
        contents.list(scope, owner).await.unwrap()[0].updated_at,
        T3,
        "list 读回同一个值"
    );

    // ── content_metadata:首次写 (T2, T2);第二次传 (T4, T4) → 保留首次 created_at ──
    contents
        .set_metadata(scope, ContentMetadata::new(c.id, T2))
        .await
        .unwrap();
    let m = contents.get_metadata(scope, c.id).await.unwrap();
    assert_eq!((m.created_at, m.updated_at), (T2, T2), "首次写元数据");
    contents
        .set_metadata(scope, ContentMetadata::new(c.id, T4))
        .await
        .unwrap();
    let m = contents.get_metadata(scope, c.id).await.unwrap();
    assert_eq!(
        (m.created_at, m.updated_at),
        (T2, T4),
        "二次写:created_at 保留首次的,updated_at 取新值"
    );
    let many = contents.get_metadata_many(scope, &[c.id]).await.unwrap();
    assert_eq!(many[&c.id].updated_at, T4, "批量读回同一个值");

    // ── object_metadata:同上 ──
    objects
        .set_metadata(scope, ObjectMetadata::new(o.id, T2))
        .await
        .unwrap();
    let om = objects.get_metadata(scope, o.id).await.unwrap();
    assert_eq!((om.created_at, om.updated_at), (T2, T2), "首次写对象元数据");
    objects
        .set_metadata(scope, ObjectMetadata::new(o.id, T4))
        .await
        .unwrap();
    let om = objects.get_metadata(scope, o.id).await.unwrap();
    assert_eq!((om.created_at, om.updated_at), (T2, T4));

    // ── 软删(读不回来:PG 入口另用 SQL 核对 deleted_at = updated_at = T5)──
    objects.soft_delete(scope, o.id, T5, None).await.unwrap();
    contents.soft_delete(scope, c.id, T5, None).await.unwrap();
    SoftDeleted {
        scope,
        content_id: c.id,
        object_id: o.id,
    }
}

/// [`seed_one`] 铺下的一套行。
struct Seeded {
    content_id: Uuid,
    object_id: Uuid,
    object_key: String,
}

/// 在 `scope` 下铺一条 content + 元数据 + object + 对象元数据。
async fn seed_one(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
    scope: ContentScope,
    owner: Uuid,
) -> Seeded {
    let c = contents
        .create(scope, new_content(owner, "seed"), None)
        .await
        .unwrap();
    contents
        .set_metadata(scope, content_metadata(c.id, 3))
        .await
        .unwrap();
    let key = format!("seed/{}/{}", c.id, Uuid::now_v7());
    let o = objects
        .create(scope, new_object(c.id, &key), None)
        .await
        .unwrap();
    objects
        .set_metadata(scope, object_metadata(o.id, 3))
        .await
        .unwrap();
    Seeded {
        content_id: c.id,
        object_id: o.id,
        object_key: key,
    }
}

/// `other` 作用域对 `seeded` **全不可见**:取单条 / 写 / 删 → NotFound,批量 / 列表 → 空。
async fn assert_invisible(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
    other: ContentScope,
    owner: Uuid,
    seeded: &Seeded,
) {
    let (cid, oid, key) = (
        seeded.content_id,
        seeded.object_id,
        seeded.object_key.as_str(),
    );
    assert!(is_not_found(contents.get(other, cid).await));
    assert_open_is_not_found(contents, objects, other, cid).await;
    assert!(contents.get_many(other, &[cid]).await.unwrap().is_empty());
    assert!(contents.list(other, owner).await.unwrap().is_empty());
    assert!(is_not_found(contents.get_metadata(other, cid).await));
    assert!(
        contents
            .get_metadata_many(other, &[cid])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(is_not_found(
        contents
            .set_metadata(other, content_metadata(cid, 99))
            .await
    ));
    let fake = Content::new(cid, other, new_content(owner, "hijack"));
    assert!(is_not_found(
        contents.update(other, &fake, now(), None).await
    ));
    assert!(is_not_found(
        contents
            .set_status(other, cid, ContentStatus::Archived, now(), None)
            .await
    ));
    assert!(is_not_found(
        contents.soft_delete(other, cid, now(), None).await
    ));

    assert!(is_not_found(objects.get(other, oid).await));
    assert!(
        objects
            .list_by_content(other, cid)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(is_not_found(
        objects.get_by_location(other, &location(key)).await
    ));
    assert!(is_not_found(objects.get_metadata(other, oid).await));
    assert!(is_not_found(
        objects.set_metadata(other, object_metadata(oid, 99)).await
    ));
    assert!(is_not_found(
        objects
            .set_status(other, oid, ObjectStatus::Failed, now(), None)
            .await
    ));
    assert!(is_not_found(
        objects.soft_delete(other, oid, now(), None).await
    ));
}

/// 越权尝试之后,属主作用域看到的一切原样未动。
async fn assert_untouched(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
    owner_scope: ContentScope,
    seeded: &Seeded,
) {
    let (cid, oid) = (seeded.content_id, seeded.object_id);
    let c = contents.get(owner_scope, cid).await.unwrap();
    assert_eq!(c.name.as_deref(), Some("seed"));
    assert_eq!(c.status, ContentStatus::Created);
    assert_eq!(c.tenant_id, owner_scope.tenant_id());
    assert_eq!(
        contents
            .get_metadata(owner_scope, cid)
            .await
            .unwrap()
            .file_size,
        Some(3)
    );
    let o = objects.get(owner_scope, oid).await.unwrap();
    assert_eq!(o.status, ObjectStatus::Created);
    assert_eq!(
        objects
            .get_metadata(owner_scope, oid)
            .await
            .unwrap()
            .size_bytes,
        Some(3)
    );
}

/// 跨租户:租户 B 按 ID 取 / 改 / 删租户 A 的内容与对象 → NotFound;A 的数据原样。
async fn get_other_tenant_content_is_not_found_contract(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
) {
    let (a, b) = (tenant(), tenant());
    let owner = Uuid::now_v7();
    let seeded = seed_one(contents, objects, a, owner).await;
    assert_invisible(contents, objects, b, owner, &seeded).await;
    assert_untouched(contents, objects, a, &seeded).await;
}

/// 列表只回当前租户(同一 owner 在两个租户里各有内容)。
async fn list_only_current_tenant_contract(contents: &impl ContentRepo, objects: &impl ObjectRepo) {
    let (a, b) = (tenant(), tenant());
    let owner = Uuid::now_v7();
    let a1 = seed_one(contents, objects, a, owner).await.content_id;
    let a2 = seed_one(contents, objects, a, owner).await.content_id;
    let b1 = seed_one(contents, objects, b, owner).await.content_id;

    let la = contents.list(a, owner).await.unwrap();
    let la_ids: Vec<Uuid> = la.iter().map(|c| c.id).collect();
    assert_eq!(la_ids, vec![a2, a1], "A 只看到自己的两条(id desc)");
    assert!(la.iter().all(|c| c.tenant_id == a.tenant_id()));
    let lb = contents.list(b, owner).await.unwrap();
    let lb_ids: Vec<Uuid> = lb.iter().map(|c| c.id).collect();
    assert_eq!(lb_ids, vec![b1]);
    assert_eq!(
        contents.get_many(a, &[a1, a2, b1]).await.unwrap().len(),
        2,
        "get_many 混传两个租户的 id → 只回当前租户的"
    );
    assert!(
        contents
            .list(ContentScope::Personal, owner)
            .await
            .unwrap()
            .is_empty(),
        "个人作用域下同一 owner 什么都没有"
    );
}

/// 个人内容(tenant_id = NULL)对任何租户作用域(含默认租户)都不可见。
async fn personal_scope_invisible_to_tenant_scope_contract(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
) {
    let owner = Uuid::now_v7();
    let p = ContentScope::Personal;
    let seeded = seed_one(contents, objects, p, owner).await;
    assert_eq!(
        contents.get(p, seeded.content_id).await.unwrap().tenant_id,
        None
    );
    assert_eq!(contents.list(p, owner).await.unwrap().len(), 1);
    assert!(
        contents.list(p, Uuid::now_v7()).await.unwrap().is_empty(),
        "个人列表按 owner 过滤:别人的个人内容不在我的列表里"
    );

    let default = ContentScope::try_new_tenant(DEFAULT_TENANT_ID).unwrap();
    for t in [tenant(), default] {
        assert_invisible(contents, objects, t, owner, &seeded).await;
    }
    assert_untouched(contents, objects, p, &seeded).await;
}

/// 租户内容对个人作用域不可见。
async fn tenant_scope_invisible_to_personal_scope_contract(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
) {
    let owner = Uuid::now_v7();
    let t = tenant();
    let seeded = seed_one(contents, objects, t, owner).await;
    assert_invisible(contents, objects, ContentScope::Personal, owner, &seeded).await;
    assert_untouched(contents, objects, t, &seeded).await;
}

/// 两种合并读此刻的结果 = 分三次读(内容、元数据、对象列表)拼起来的;不带元数据的那种,取元数据报 `Internal`。
async fn assert_opened_like_separate_reads(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
    scope: ContentScope,
    content_id: Uuid,
) {
    let opened = objects
        .open_content(contents, scope, content_id)
        .await
        .unwrap();
    let content = contents.get(scope, content_id).await.unwrap();
    assert_eq!(opened.content, content);
    let metadata = contents.get_metadata(scope, content_id).await.ok();
    assert_eq!(opened.metadata().unwrap(), metadata.as_ref());
    assert_eq!(opened.clone().into_metadata().unwrap(), metadata);
    let listed = objects.list_by_content(scope, content_id).await.unwrap();
    assert_eq!(opened.objects().unwrap(), listed);
    assert_eq!(opened.into_objects().unwrap(), listed);

    let bare = objects
        .open_content_without_metadata(contents, scope, content_id)
        .await
        .unwrap();
    assert_eq!(bare.content, content);
    assert_eq!(bare.objects().unwrap(), listed);
    assert!(matches!(bare.metadata(), Err(ContentError::Internal(_))));
}

/// 两种合并读都看不见这条内容(→ `NotFound`)。
async fn assert_open_is_not_found(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
    scope: ContentScope,
    content_id: Uuid,
) {
    let opened = objects.open_content(contents, scope, content_id).await;
    assert!(is_not_found(opened));
    let bare = objects.open_content_without_metadata(contents, scope, content_id);
    assert!(is_not_found(bare.await));
}

/// 合并读:内容生命周期的每一步都和分三次读一模一样 —— 没有元数据、没有对象、多个对象(建序、去掉已软删的)、
/// 各字段填满;同作用域的别的内容不混进来;软删后 → `NotFound`。
async fn open_content_contract(contents: &impl ContentRepo, objects: &impl ObjectRepo) {
    for scope in [tenant(), ContentScope::Personal] {
        let owner = Uuid::now_v7();
        assert_open_is_not_found(contents, objects, scope, Uuid::now_v7()).await;
        // 同一作用域里另有一条齐全的内容:下面每一步都不该看到它的行
        seed_one(contents, objects, scope, owner).await;

        let mut new = new_content(owner, "opened");
        new.owner_type = Some("user".into());
        new.description = Some("描述".into());
        new.document_type = Some("pdf".into());
        new.derivation_type = Some("original".into());
        let id = contents.create(scope, new, None).await.unwrap().id;
        assert_opened_like_separate_reads(contents, objects, scope, id).await;
        let opened = objects.open_content(contents, scope, id).await.unwrap();
        assert_eq!(opened.metadata().unwrap(), None, "没写过元数据不算错");
        assert!(opened.objects().unwrap().is_empty(), "没有对象不算错");

        let mut metadata = content_metadata(id, i64::MAX);
        metadata.tags = vec!["带,逗号".into(), "\"quoted\"".into(), String::new()];
        metadata.file_name = Some("f".into());
        metadata.mime_type = Some("text/plain".into());
        metadata.checksum = Some("c".into());
        metadata.checksum_algorithm = Some("sha256".into());
        metadata.metadata = serde_json::json!({"a": [1, {"b": null}], "中文": "值"});
        contents.set_metadata(scope, metadata).await.unwrap();
        assert_opened_like_separate_reads(contents, objects, scope, id).await;

        let mut ids = Vec::new();
        for index in 0..4 {
            let mut object = new_object(id, &format!("{id}/{index}"));
            object.storage_class = Some("cold".into());
            object.file_name = Some(format!("{index}.bin"));
            object.object_type = Some("part".into());
            ids.push(objects.create(scope, object, None).await.unwrap().id);
            assert_opened_like_separate_reads(contents, objects, scope, id).await;
        }
        for (object_id, status) in [
            (ids[0], ObjectStatus::Failed),
            (ids[1], ObjectStatus::Uploaded),
            (ids[2], ObjectStatus::Uploaded),
        ] {
            objects
                .set_status(scope, object_id, status, now(), None)
                .await
                .unwrap();
        }
        contents
            .set_status(scope, id, ContentStatus::Uploaded, now(), None)
            .await
            .unwrap();
        assert_opened_like_separate_reads(contents, objects, scope, id).await;
        let opened = objects.open_content(contents, scope, id).await.unwrap();
        assert_eq!(opened.objects().unwrap().len(), 4);
        assert_eq!(
            opened.primary_object().unwrap().id,
            ids[1],
            "主对象 = 最早建的已上传对象"
        );

        objects
            .soft_delete(scope, ids[1], now(), None)
            .await
            .unwrap();
        assert_opened_like_separate_reads(contents, objects, scope, id).await;
        let opened = objects.open_content(contents, scope, id).await.unwrap();
        assert_eq!(opened.primary_object().unwrap().id, ids[2]);

        contents.soft_delete(scope, id, now(), None).await.unwrap();
        assert_open_is_not_found(contents, objects, scope, id).await;
    }
}

/// 开账的输入:`owner` 的一条内容,其余默认。
fn new_upload(owner: Uuid) -> NewUpload {
    NewUpload::new(NewContent::new(owner, T1), "memory".to_owned())
}

/// 上传开账:返回的两行就是库里的两行(都是 created,时间戳 = 传入时刻);没给 key 按作用域生成、给了原样用;
/// 声明了元数据就一起写下、没声明不写。撞存活 key → `Conflict`,内容行留下、没有对象;nil 租户什么都不写。
async fn create_upload_contract(contents: &impl ContentRepo, objects: &impl ObjectRepo) {
    for scope in [tenant(), ContentScope::Personal] {
        let owner = Uuid::now_v7();
        // 最少的输入
        let rows = objects
            .create_upload(contents, scope, new_upload(owner), None)
            .await
            .unwrap();
        let (content, object) = (rows.content, rows.object);
        assert_eq!(
            content,
            Content::new(content.id, scope, NewContent::new(owner, T1))
        );
        let head = match scope.tenant_id() {
            Some(tenant_id) => format!("tenants/{tenant_id}"),
            None => format!("personal/{owner}"),
        };
        assert_key(&object.object_key, &head, content.id);
        assert_eq!(
            object,
            Object::new(
                object.id,
                NewObject::new(content.id, location(&object.object_key), T1)
            )
        );
        assert_eq!(contents.get(scope, content.id).await.unwrap(), content);
        assert_eq!(objects.get(scope, object.id).await.unwrap(), object);
        assert!(is_not_found(contents.get_metadata(scope, content.id).await));
        assert!(is_not_found(objects.get_metadata(scope, object.id).await));

        // 填满
        let key = format!("{head}/explicit/{}", Uuid::now_v7());
        let mut full = new_upload(owner);
        full.content.name = Some("n".into());
        full.content.owner_type = Some("user".into());
        full.content.description = Some("d".into());
        full.content.document_type = Some("pdf".into());
        full.content.derivation_type = Some("original".into());
        full.object_key = Some(key.clone());
        full.file_name = Some("f.pdf".into());
        let mut declared = NewContentMetadata::new();
        declared.tags = vec!["a".into(), "b".into()];
        declared.file_name = Some("声明的名字.pdf".into());
        declared.mime_type = Some("application/pdf".into());
        declared.metadata = serde_json::json!({"k": [1, null]});
        full.metadata = Some(declared.clone());
        let rows = objects
            .create_upload(contents, scope, full.clone(), Some("alice"))
            .await
            .unwrap();
        let content = Content::new(rows.content.id, scope, full.content.clone());
        assert_eq!(rows.content, content);
        let mut new = NewObject::new(content.id, location(&key), T1);
        new.file_name = Some("f.pdf".into());
        assert_eq!(rows.object, Object::new(rows.object.id, new));
        let mut metadata = ContentMetadata::new(content.id, T1);
        metadata.tags = declared.tags;
        metadata.file_name = declared.file_name;
        metadata.mime_type = declared.mime_type;
        metadata.metadata = declared.metadata;
        assert_eq!(
            contents.get_metadata(scope, content.id).await.unwrap(),
            metadata
        );

        // 撞 key:Conflict;内容行留下,没有对象、没有元数据
        assert!(matches!(
            objects
                .create_upload(contents, scope, full.clone(), None)
                .await,
            Err(ContentError::Conflict(_))
        ));
        let listed = contents.list(scope, owner).await.unwrap();
        assert_eq!(listed.len(), 3);
        let orphan = &listed[0];
        assert_eq!(
            *orphan,
            Content::new(orphan.id, scope, full.content.clone())
        );
        assert!(
            objects
                .list_by_content(scope, orphan.id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(is_not_found(contents.get_metadata(scope, orphan.id).await));
        // 同一个 key 换个后端不算撞
        full.storage_backend_name = "other".into();
        let rows = objects.create_upload(contents, scope, full, None).await;
        assert_eq!(rows.unwrap().object.storage_backend_name, "other");
    }
    let owner = Uuid::now_v7();
    let nil = ContentScope::Tenant(Uuid::nil());
    assert!(is_invalid(
        objects
            .create_upload(contents, nil, new_upload(owner), None)
            .await
    ));
}

/// 一次开账的结果 + 它在库里此刻的全貌。
async fn open_upload(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
    scope: ContentScope,
    metadata: Option<NewContentMetadata>,
) -> UploadRows {
    let mut upload = new_upload(Uuid::now_v7());
    upload.metadata = metadata;
    objects
        .create_upload(contents, scope, upload, None)
        .await
        .unwrap()
}

/// `rows` 的对象在 `at` 时刻、大小 `size` 的对象元数据。
fn stored_metadata(rows: &UploadRows, size: i64, at: OffsetDateTime) -> ObjectMetadata {
    let mut metadata = ObjectMetadata::new(rows.object.id, at);
    metadata.size_bytes = Some(size);
    metadata.mime_type = Some("text/plain".into());
    metadata.etag = Some(format!("etag-{size}"));
    metadata
}

/// 上传销账:两行翻成 uploaded(`updated_at` = 销账时刻),返回的就是库里的;对象元数据整份 upsert;内容元数据给了整份就
/// upsert、没给只补已有那行的大小。重复销账保留首次的 `created_at`。看不见的行 → `NotFound`。
async fn settle_upload_contract(contents: &impl ContentRepo, objects: &impl ObjectRepo) {
    for scope in [tenant(), ContentScope::Personal] {
        // 一步上传的用法:整份写内容元数据;再销一次换成新的一份
        let rows = open_upload(contents, objects, scope, None).await;
        let (content_id, object_id) = (rows.content.id, rows.object.id);
        for (size, at) in [(5, T2), (6, T3)] {
            let object_metadata = stored_metadata(&rows, size, at);
            let mut metadata = ContentMetadata::new(content_id, at);
            metadata.tags = vec![format!("t{size}")];
            metadata.file_size = Some(size);
            let mut settlement = UploadSettlement::new(content_id, object_metadata.clone(), at);
            settlement.content_metadata = Some(metadata.clone());
            let settled = objects
                .settle_upload(contents, scope, settlement, Some("bob"))
                .await
                .unwrap();
            let mut expected = rows.clone();
            expected.content.status = ContentStatus::Uploaded;
            expected.content.updated_at = at;
            expected.object.status = ObjectStatus::Uploaded;
            expected.object.updated_at = at;
            assert_eq!(settled, expected);
            assert_eq!(
                contents.get(scope, content_id).await.unwrap(),
                expected.content
            );
            assert_eq!(
                objects.get(scope, object_id).await.unwrap(),
                expected.object
            );
            metadata.created_at = T2; // 首次写下的时刻
            assert_eq!(
                contents.get_metadata(scope, content_id).await.unwrap(),
                metadata
            );
            let mut expected = object_metadata;
            expected.created_at = T2;
            assert_eq!(
                objects.get_metadata(scope, object_id).await.unwrap(),
                expected
            );
        }

        // 两步上传的用法:只补大小,其余不动
        let mut declared = NewContentMetadata::new();
        declared.tags = vec!["a".into()];
        declared.file_name = Some("f".into());
        declared.mime_type = Some("text/markdown".into());
        declared.metadata = serde_json::json!({"k": 1});
        let rows = open_upload(contents, objects, scope, Some(declared)).await;
        let mut metadata = contents.get_metadata(scope, rows.content.id).await.unwrap();
        let settlement = UploadSettlement::new(rows.content.id, stored_metadata(&rows, 7, T2), T2);
        objects
            .settle_upload(contents, scope, settlement, None)
            .await
            .unwrap();
        metadata.file_size = Some(7);
        metadata.updated_at = T2;
        assert_eq!(
            contents.get_metadata(scope, rows.content.id).await.unwrap(),
            metadata
        );
        // 没有内容元数据 → 不凭空建一行
        let rows = open_upload(contents, objects, scope, None).await;
        let settlement = UploadSettlement::new(rows.content.id, stored_metadata(&rows, 7, T2), T2);
        objects
            .settle_upload(contents, scope, settlement, None)
            .await
            .unwrap();
        assert!(is_not_found(
            contents.get_metadata(scope, rows.content.id).await
        ));
    }
    settle_upload_of_missing_rows_contract(contents, objects).await;
    settle_upload_checks_metadata_parent_contract(contents, objects).await;
}

/// 直接调端口时,`content_metadata` 里的内容 id 可能和 `content_id` 对不上:那份元数据按**它自己的** id 验父行 ——
/// 别的作用域 / 已软删 / 不存在的内容写不进去(不致命,两行照翻),本作用域里另一条存活内容则写在那一条上。
/// 不验的话,借 FK 不受 RLS 约束,能把本租户的一行元数据挂到别的租户的内容上,对方从此写不了自己的元数据。
async fn settle_upload_checks_metadata_parent_contract(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
) {
    let (scope, theirs) = (tenant(), tenant());
    let mut ids = Vec::new();
    for owner_scope in [theirs, ContentScope::Personal, scope, scope] {
        let new = new_content(Uuid::now_v7(), "target");
        ids.push(contents.create(owner_scope, new, None).await.unwrap().id);
    }
    let [foreign, personal, deleted, sibling] = ids[..] else {
        unreachable!("上面建了四条");
    };
    contents
        .soft_delete(scope, deleted, now(), None)
        .await
        .unwrap();

    for (target, written) in [
        (foreign, false),
        (personal, false),
        (deleted, false),
        (Uuid::now_v7(), false),
        (sibling, true),
    ] {
        let rows = open_upload(contents, objects, scope, None).await;
        let mut planted = ContentMetadata::new(target, T2);
        planted.file_name = Some("planted".into());
        let object_metadata = stored_metadata(&rows, 5, T2);
        let mut settlement = UploadSettlement::new(rows.content.id, object_metadata, T2);
        settlement.content_metadata = Some(planted.clone());
        let settled = objects
            .settle_upload(contents, scope, settlement, None)
            .await
            .unwrap();
        assert_eq!(settled.content.status, ContentStatus::Uploaded);
        assert_eq!(settled.object.status, ObjectStatus::Uploaded);
        let own = contents.get_metadata(scope, rows.content.id).await;
        assert!(is_not_found(own), "对不上的那份不该落到本条内容上");
        let landed = contents.get_metadata(scope, target).await;
        if written {
            assert_eq!(landed.unwrap(), planted);
        } else {
            assert!(is_not_found(landed), "不该在看不见的内容上种下元数据");
        }
    }
    // 对方不受影响:没有多出元数据,自己照样能写
    for (victim, id) in [(theirs, foreign), (ContentScope::Personal, personal)] {
        assert!(is_not_found(contents.get_metadata(victim, id).await));
        contents
            .set_metadata(victim, content_metadata(id, 1))
            .await
            .unwrap();
    }
}

/// 销账时行不在了:对象不在 → 什么都不动;内容不在 → 对象已经翻了、它的元数据也写了(先翻对象);
/// 别的作用域来销 → `NotFound`,原样不动。
async fn settle_upload_of_missing_rows_contract(
    contents: &impl ContentRepo,
    objects: &impl ObjectRepo,
) {
    let scope = tenant();
    let declared = || Some(NewContentMetadata::new());
    let settlement = |rows: &UploadRows| {
        UploadSettlement::new(rows.content.id, stored_metadata(rows, 5, T2), T2)
    };

    let rows = open_upload(contents, objects, scope, declared()).await;
    let metadata = contents.get_metadata(scope, rows.content.id).await.unwrap();
    for other in [tenant(), ContentScope::Personal] {
        let settled = objects
            .settle_upload(contents, other, settlement(&rows), None)
            .await;
        assert!(is_not_found(settled));
    }
    let nil = ContentScope::Tenant(Uuid::nil());
    assert!(is_invalid(
        objects
            .settle_upload(contents, nil, settlement(&rows), None)
            .await
    ));
    assert_eq!(
        objects.get(scope, rows.object.id).await.unwrap(),
        rows.object
    );
    objects
        .soft_delete(scope, rows.object.id, T1, None)
        .await
        .unwrap();
    let settled = objects
        .settle_upload(contents, scope, settlement(&rows), None)
        .await;
    assert!(is_not_found(settled), "对象不在了");
    assert_eq!(
        contents.get(scope, rows.content.id).await.unwrap(),
        rows.content
    );
    assert_eq!(
        contents.get_metadata(scope, rows.content.id).await.unwrap(),
        metadata
    );
    assert!(is_not_found(
        objects.get_metadata(scope, rows.object.id).await
    ));

    let rows = open_upload(contents, objects, scope, declared()).await;
    let metadata = contents.get_metadata(scope, rows.content.id).await.unwrap();
    contents
        .soft_delete(scope, rows.content.id, T1, None)
        .await
        .unwrap();
    let settled = objects
        .settle_upload(contents, scope, settlement(&rows), None)
        .await;
    assert!(is_not_found(settled), "内容不在了");
    let object = objects.get(scope, rows.object.id).await.unwrap();
    assert_eq!(
        (object.status, object.updated_at),
        (ObjectStatus::Uploaded, T2)
    );
    assert_eq!(
        objects
            .get_metadata(scope, rows.object.id)
            .await
            .unwrap()
            .size_bytes,
        Some(5)
    );
    assert_eq!(
        contents.get_metadata(scope, rows.content.id).await.unwrap(),
        metadata
    );
}

fn is_invalid<T>(r: Result<T, ContentError>) -> bool {
    matches!(r, Err(ContentError::InvalidInput(_)))
}

/// nil UUID 永远不是合法租户:构造拒、仓储入口也拒(防直接写 `ContentScope::Tenant(Uuid::nil())`)。
async fn nil_tenant_rejected_contract(contents: &impl ContentRepo, objects: &impl ObjectRepo) {
    assert!(is_invalid(ContentScope::try_new_tenant(Uuid::nil())));
    assert!(ContentScope::try_new_tenant(DEFAULT_TENANT_ID).is_ok());

    let nil = ContentScope::Tenant(Uuid::nil());
    let owner = Uuid::now_v7();
    assert!(is_invalid(
        contents.create(nil, new_content(owner, "x"), None).await
    ));
    assert!(is_invalid(contents.get(nil, Uuid::now_v7()).await));
    assert!(is_invalid(contents.list(nil, owner).await));
    assert!(is_invalid(contents.get_many(nil, &[Uuid::now_v7()]).await));
    assert!(is_invalid(objects.get(nil, Uuid::now_v7()).await));
    assert!(is_invalid(
        objects.open_content(contents, nil, Uuid::now_v7()).await
    ));
    let bare = objects.open_content_without_metadata(contents, nil, Uuid::now_v7());
    assert!(is_invalid(bare.await));
    // 合法租户建的内容,拿 nil 作用域也碰不到(报 InvalidInput,而不是"看见")。
    let c = contents
        .create(tenant(), new_content(owner, "ok"), None)
        .await
        .unwrap();
    assert!(is_invalid(
        objects
            .create(nil, new_object(c.id, &format!("nil/{}", c.id)), None)
            .await
    ));
    assert!(is_invalid(
        contents.soft_delete(nil, c.id, now(), None).await
    ));
}

fn upload_input(owner: Uuid, object_key: Option<String>) -> UploadContentInput {
    let mut input = UploadContentInput::new(owner, Bytes::from_static(b"bytes"));
    input.name = Some("doc".into());
    input.object_key = object_key;
    input.file_name = Some("doc.txt".into());
    input.mime_type = Some("text/plain".into());
    input
}

/// 断言 key = `{prefix}/{content_id}/{uuid}`。
fn assert_key(key: &str, prefix: &str, content_id: Uuid) {
    let head = format!("{prefix}/{content_id}/");
    let rest = key
        .strip_prefix(&head)
        .unwrap_or_else(|| panic!("key {key} 应以 {head} 开头"));
    assert!(Uuid::parse_str(rest).is_ok(), "key 尾段应是 uuid: {key}");
}

/// 服务 mint 的对象 key 带作用域前缀:租户 `tenants/{tenant_id}/{content_id}/{uuid}`、
/// 个人 `personal/{owner_id}/{content_id}/{uuid}`;调用方显式传的、本作用域前缀下的 key 原样保留。
async fn object_key_has_tenant_prefix_contract(
    contents: Arc<dyn ContentRepo>,
    objects: Arc<dyn ObjectRepo>,
) {
    let svc = ContentService::new(
        contents,
        objects,
        Arc::new(InMemoryObjectStore::new()),
        "memory",
    );
    let owner = Uuid::now_v7();
    let t = Uuid::now_v7();
    let ts = ContentScope::try_new_tenant(t).unwrap();

    let up = svc
        .upload_content(ts, upload_input(owner, None), None)
        .await
        .unwrap();
    assert_key(
        &up.object.object_key,
        &format!("tenants/{t}"),
        up.content.id,
    );
    assert_eq!(up.content.tenant_id, Some(t));
    // 字节在本作用域可读,换个租户 → NotFound
    assert_eq!(
        &svc.download_content(ts, up.content.id).await.unwrap()[..],
        b"bytes"
    );
    assert!(is_not_found(
        svc.download_content(tenant(), up.content.id).await
    ));

    let pu = svc
        .upload_content(ContentScope::Personal, upload_input(owner, None), None)
        .await
        .unwrap();
    assert_key(
        &pu.object.object_key,
        &format!("personal/{owner}"),
        pu.content.id,
    );
    assert_eq!(pu.content.tenant_id, None);

    let pr = svc
        .prepare_upload(ts, prepare_input(owner, None), None)
        .await
        .unwrap();
    assert_key(
        &pr.object.object_key,
        &format!("tenants/{t}"),
        pr.content.id,
    );

    // 调用方给的、本作用域前缀下的 key 原样保留(不再加前缀)
    let custom = format!("tenants/{t}/custom/{}", Uuid::now_v7());
    let cu = svc
        .upload_content(ts, upload_input(owner, Some(custom.clone())), None)
        .await
        .unwrap();
    assert_eq!(cu.object.object_key, custom);
}

fn prepare_input(owner: Uuid, object_key: Option<String>) -> PrepareUploadInput {
    let mut input = PrepareUploadInput::new(owner);
    input.object_key = object_key;
    input
}

/// 调用方显式给的 object_key 必须在本作用域前缀下(租户 `tenants/{tenant_id}/`、个人 `personal/{owner_id}/`):
/// 租户 A 传 `tenants/{B}/x`、个人传别人的 `personal/{other}/x`、无前缀、`..` 越级、前缀后为空 → `InvalidInput`,
/// 且被拒的请求**不留任何行**(校验在建行之前);一步上传和两步上传 prepare 同一规则。合法前缀照常可用。
async fn explicit_object_key_must_have_scope_prefix_contract(
    contents: Arc<dyn ContentRepo>,
    objects: Arc<dyn ObjectRepo>,
) {
    let svc = ContentService::new(
        contents.clone(),
        objects,
        Arc::new(InMemoryObjectStore::new()),
        "memory",
    );
    let owner = Uuid::now_v7();
    let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
    let sa = ContentScope::try_new_tenant(a).unwrap();
    let other_owner = Uuid::now_v7();

    let bad_for_a = [
        format!("tenants/{b}/x"),                // 别的租户的前缀
        format!("tenants/{a}"),                  // 少了结尾 /,不算在前缀下
        format!("tenants/{a}/"),                 // 前缀后为空
        format!("tenants/{a}/../{b}/x"),         // .. 越级到 B
        format!("tenants/{a}/x\\..\\..\\{b}/y"), // 反斜杠 .. 也拒
        format!("personal/{owner}/x"),           // 个人前缀不能在租户作用域用
        "x".to_owned(),                          // 无前缀
    ];
    for key in &bad_for_a {
        assert!(
            is_invalid(
                svc.upload_content(sa, upload_input(owner, Some(key.clone())), None)
                    .await
            ),
            "upload: 租户 A 用 {key} 应被拒"
        );
        assert!(
            is_invalid(
                svc.prepare_upload(sa, prepare_input(owner, Some(key.clone())), None)
                    .await
            ),
            "prepare: 租户 A 用 {key} 应被拒"
        );
    }
    let bad_for_personal = [
        format!("personal/{other_owner}/x"), // 别人的个人前缀
        format!("tenants/{a}/x"),            // 租户前缀不能在个人作用域用
    ];
    for key in &bad_for_personal {
        assert!(
            is_invalid(
                svc.upload_content(
                    ContentScope::Personal,
                    upload_input(owner, Some(key.clone())),
                    None
                )
                .await
            ),
            "upload: 个人作用域用 {key} 应被拒"
        );
        assert!(
            is_invalid(
                svc.prepare_upload(
                    ContentScope::Personal,
                    prepare_input(owner, Some(key.clone())),
                    None
                )
                .await
            ),
            "prepare: 个人作用域用 {key} 应被拒"
        );
    }
    assert!(
        contents.list(sa, owner).await.unwrap().is_empty(),
        "被拒的请求一行都没建(校验先于建 content 行)"
    );
    assert!(
        contents
            .list(ContentScope::Personal, owner)
            .await
            .unwrap()
            .is_empty(),
        "被拒的请求一行都没建(校验先于建 content 行)"
    );

    // 合法前缀:原样用
    let ka = format!("tenants/{a}/mine/{}", Uuid::now_v7());
    let up = svc
        .upload_content(sa, upload_input(owner, Some(ka.clone())), None)
        .await
        .unwrap();
    assert_eq!(up.object.object_key, ka);
    let ka2 = format!("tenants/{a}/two-step/{}", Uuid::now_v7());
    let pr = svc
        .prepare_upload(sa, prepare_input(owner, Some(ka2.clone())), None)
        .await
        .unwrap();
    assert_eq!(pr.object.object_key, ka2);
    let kp = format!("personal/{owner}/avatar/{}", Uuid::now_v7());
    let pu = svc
        .upload_content(
            ContentScope::Personal,
            upload_input(owner, Some(kp.clone())),
            None,
        )
        .await
        .unwrap();
    assert_eq!(pu.object.object_key, kp);
}

// ── 入口 1:内存(零 DB,默认 cargo test 就编译+跑)──
#[tokio::test]
async fn memory_satisfies_content_contract() {
    use content::{InMemoryContentRepo, InMemoryObjectRepo};
    content_repo_contract(&InMemoryContentRepo::new(), &InMemoryObjectRepo::new()).await;
}

/// 内存侧的作用域隔离契约(与 `pg` 模块同名同断言)。
mod memory {
    use super::*;
    use content::{InMemoryContentRepo, InMemoryObjectRepo};

    fn repos() -> (InMemoryContentRepo, InMemoryObjectRepo) {
        (InMemoryContentRepo::new(), InMemoryObjectRepo::new())
    }

    /// 软删的时间戳在内存实现里读不到(行不可见,这里只核对确实读不回):
    /// 由 `content_service.rs` 的单测经内部原始行核对。
    #[tokio::test]
    async fn timestamps_follow_input() {
        let (c, o) = repos();
        let deleted = timestamps_follow_input_contract(&c, &o).await;
        assert!(is_not_found(c.get(deleted.scope, deleted.content_id).await));
        assert!(is_not_found(o.get(deleted.scope, deleted.object_id).await));
    }

    #[tokio::test]
    async fn get_other_tenant_content_is_not_found() {
        let (c, o) = repos();
        get_other_tenant_content_is_not_found_contract(&c, &o).await;
    }

    #[tokio::test]
    async fn list_only_current_tenant() {
        let (c, o) = repos();
        list_only_current_tenant_contract(&c, &o).await;
    }

    #[tokio::test]
    async fn personal_scope_invisible_to_tenant_scope() {
        let (c, o) = repos();
        personal_scope_invisible_to_tenant_scope_contract(&c, &o).await;
    }

    #[tokio::test]
    async fn tenant_scope_invisible_to_personal_scope() {
        let (c, o) = repos();
        tenant_scope_invisible_to_personal_scope_contract(&c, &o).await;
    }

    #[tokio::test]
    async fn open_content() {
        let (c, o) = repos();
        open_content_contract(&c, &o).await;
    }

    #[tokio::test]
    async fn create_upload() {
        let (c, o) = repos();
        create_upload_contract(&c, &o).await;
    }

    #[tokio::test]
    async fn settle_upload() {
        let (c, o) = repos();
        settle_upload_contract(&c, &o).await;
    }

    #[tokio::test]
    async fn nil_tenant_rejected() {
        let (c, o) = repos();
        nil_tenant_rejected_contract(&c, &o).await;
    }

    #[tokio::test]
    async fn object_key_has_tenant_prefix() {
        object_key_has_tenant_prefix_contract(
            Arc::new(InMemoryContentRepo::new()),
            Arc::new(InMemoryObjectRepo::new()),
        )
        .await;
    }

    #[tokio::test]
    async fn explicit_object_key_must_have_scope_prefix() {
        explicit_object_key_must_have_scope_prefix_contract(
            Arc::new(InMemoryContentRepo::new()),
            Arc::new(InMemoryObjectRepo::new()),
        )
        .await;
    }
}

// ── 入口 2:PG(需 --features pg-conformance + 连 content role 的 pg)──
// bootstrap 内联在本文件(不走 #[path] include):sqlx::migrate! 相对 content crate 的 CARGO_MANIFEST_DIR 解析,稳。
#[cfg(feature = "pg-conformance")]
mod pg {
    use super::*;
    use std::collections::BTreeMap;
    use std::future::{self, Future};
    use std::pin::pin;
    use std::task::Poll;
    use std::time::{Duration, Instant};

    use content::{PgContentRepo, PgObjectRepo};
    use sqlx::migrate::Migrator;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use sqlx::{AssertSqlSafe, Executor, PgConnection, PgPool};
    use tokio::time as tokio_time;

    /// 编译期内嵌 content crate 的 migrations/(相对 content crate 的 CARGO_MANIFEST_DIR)。
    static CONTENT_MIGRATOR: Migrator = sqlx::migrate!("./migrations");

    /// 测试专用的运行时账号:NOLOGIN、NOBYPASSRLS、非 owner,只有 DML。连接账号(content)经
    /// `SET ROLE` 切过去 —— RLS 按 current_user 判定,所以仓储真的跑在 RLS 之下。
    /// 不依赖 baserust 的账号拆分(库自包含);角色是集群级的,建一次后续复用(幂等)。
    const RT_ROLE: &str = "content_rt";

    /// 两个连接池:`owner` = 跑迁移、拥有表的连接账号;`rt` = 每条连接 SET ROLE content_rt。
    pub(super) struct Pools {
        pub(super) owner: PgPool,
        pub(super) rt: PgPool,
    }

    /// 连临时库(连接账号 = owner)并建 content schema(不跑迁移)。
    async fn owner_pool(opts: PgPoolOptions, conn: PgConnectOptions) -> PgPool {
        let owner = opts.connect_with(conn).await.expect("连测试库");
        owner
            .execute("create schema if not exists content")
            .await
            .expect("建 content schema");
        owner
    }

    /// 确保集群级角色 content_rt 存在、连接账号可 SET ROLE 过去。需要连接账号有 CREATEROLE
    /// (测试库一次性授予,见 justfile 注释 / CI)。并发测试会同时撞建角色 / 授成员关系 → 重试即可
    /// (下一轮看到已存在就跳过)。
    async fn ensure_runtime_role(owner: &PgPool) {
        let ddl = format!(
            "do $$ begin
                 if not exists (select 1 from pg_roles where rolname = '{RT_ROLE}') then
                     create role {RT_ROLE} nologin nosuperuser nobypassrls noinherit;
                 end if;
                 if not pg_has_role(current_user, '{RT_ROLE}', 'SET') then
                     execute format('grant {RT_ROLE} to %I with set true, inherit false', current_user);
                 end if;
             end $$"
        );
        let mut last = None;
        for _ in 0..20 {
            match owner.execute(AssertSqlSafe(ddl.clone())).await {
                Ok(_) => return,
                Err(e) => last = Some(e),
            }
        }
        panic!("建测试运行时账号 {RT_ROLE} 失败(连接账号需 CREATEROLE): {last:?}");
    }

    /// 给运行时账号授本库 content schema 的 USAGE + 全部表 DML(每个临时库各授一次),并开出它的连接池。
    async fn runtime_pool(owner: &PgPool, conn: PgConnectOptions) -> PgPool {
        ensure_runtime_role(owner).await;
        owner
            .execute(AssertSqlSafe(format!(
                "grant usage on schema content to {RT_ROLE};
                 grant select, insert, update, delete on all tables in schema content to {RT_ROLE};"
            )))
            .await
            .expect("授运行时账号 DML");
        PgPoolOptions::new()
            .max_connections(4)
            .after_connect(|c, _| {
                Box::pin(async move {
                    c.execute(AssertSqlSafe(format!("set role {RT_ROLE}")))
                        .await?;
                    Ok(())
                })
            })
            .connect_with(conn)
            .await
            .expect("连运行时账号池")
    }

    /// #[sqlx::test] 的干净临时库:建 schema + 跑全部迁移 + 开 owner / 运行时两个池。
    pub(super) async fn bootstrap(opts: PgPoolOptions, conn: PgConnectOptions) -> Pools {
        let owner = owner_pool(opts, conn.clone()).await;
        CONTENT_MIGRATOR.run(&owner).await.expect("跑 content 迁移");
        let rt = runtime_pool(&owner, conn).await;
        Pools { owner, rt }
    }

    fn repos(p: &Pools) -> (PgContentRepo, PgObjectRepo) {
        (
            PgContentRepo::new(p.rt.clone()),
            PgObjectRepo::new(p.rt.clone()),
        )
    }

    /// 在 `tx` 里设事务级租户上下文(直接 SQL 用例用)。
    pub(super) async fn set_tenant(tx: &mut PgConnection, tenant: Uuid) {
        sqlx::query("select set_config('app.tenant_id', $1, true)")
            .bind(tenant.to_string())
            .execute(tx)
            .await
            .unwrap();
    }

    // `sqlx::Error` 带 crate 名:和本 crate 的 `ContentError` 等同类名并存时更清楚(指南的歧义例外)。
    fn sqlstate(err: &sqlx::Error) -> Option<String> {
        err.as_database_error()
            .and_then(|d| d.code())
            .map(|c| c.into_owned())
    }

    #[sqlx::test(migrations = false)]
    async fn pg_satisfies_content_contract(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        content_repo_contract(&c, &o).await;
    }

    /// 时间戳契约 + 软删的两行用 SQL 核对:`deleted_at` = `updated_at` = 传入的时刻。
    #[sqlx::test(migrations = false)]
    async fn timestamps_follow_input(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        let deleted = timestamps_follow_input_contract(&c, &o).await;
        let tenant = deleted.scope.tenant_id().expect("契约用的是租户作用域");
        let mut tx = p.rt.begin().await.unwrap();
        set_tenant(&mut tx, tenant).await;
        for (table, id) in [
            ("content", deleted.content_id),
            ("object", deleted.object_id),
        ] {
            let row: (Option<OffsetDateTime>, OffsetDateTime) = sqlx::query_as(AssertSqlSafe(
                format!("select deleted_at, updated_at from {table} where id = $1"),
            ))
            .bind(id)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
            assert_eq!(row, (Some(T5), T5), "{table} 软删的时间戳 = 传入值");
        }
        tx.rollback().await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn get_other_tenant_content_is_not_found(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        get_other_tenant_content_is_not_found_contract(&c, &o).await;
    }

    #[sqlx::test(migrations = false)]
    async fn list_only_current_tenant(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        list_only_current_tenant_contract(&c, &o).await;
    }

    #[sqlx::test(migrations = false)]
    async fn personal_scope_invisible_to_tenant_scope(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        personal_scope_invisible_to_tenant_scope_contract(&c, &o).await;
    }

    #[sqlx::test(migrations = false)]
    async fn tenant_scope_invisible_to_personal_scope(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        tenant_scope_invisible_to_personal_scope_contract(&c, &o).await;
    }

    #[sqlx::test(migrations = false)]
    async fn open_content(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        open_content_contract(&c, &o).await;
    }

    #[sqlx::test(migrations = false)]
    async fn create_upload(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        create_upload_contract(&c, &o).await;
    }

    #[sqlx::test(migrations = false)]
    async fn settle_upload(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        settle_upload_contract(&c, &o).await;
    }

    /// 开账、销账平时真的走合并语句:各行由**同一个事务**写下(`xmin` 相同)。合并语句要是写坏了,会悄悄退回逐步写法,
    /// 别的契约照样绿 —— 靠这里发现。
    #[sqlx::test(migrations = false)]
    async fn uploads_write_all_rows_in_one_transaction(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        /// 写下这四张表里 `rows` 各行的事务号(去重)。
        async fn writers(p: &Pools, tenant: Uuid, rows: &UploadRows) -> Vec<String> {
            let mut tx = p.rt.begin().await.unwrap();
            set_tenant(&mut tx, tenant).await;
            sqlx::query_scalar(
                "select distinct xmin::text from (
                     select xmin from content where id = $1
                     union all select xmin from content_metadata where content_id = $1
                     union all select xmin from object where id = $2
                     union all select xmin from object_metadata where object_id = $2
                 ) written",
            )
            .bind(rows.content.id)
            .bind(rows.object.id)
            .fetch_all(&mut *tx)
            .await
            .unwrap()
        }
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        let scope = tenant();
        let tenant_id = scope.tenant_id().unwrap();
        for full_metadata in [true, false] {
            let declared = Some(NewContentMetadata::new());
            let rows = open_upload(&c, &o, scope, declared).await;
            assert_eq!(writers(&p, tenant_id, &rows).await.len(), 1, "开账");
            let object_metadata = stored_metadata(&rows, 5, T2);
            let mut settlement = UploadSettlement::new(rows.content.id, object_metadata, T2);
            if full_metadata {
                settlement.content_metadata = Some(ContentMetadata::new(rows.content.id, T2));
            }
            o.settle_upload(&c, scope, settlement, None).await.unwrap();
            assert_eq!(writers(&p, tenant_id, &rows).await.len(), 1, "销账");
        }
    }

    /// 合并读里三张表**各自**按作用域过滤:挂在 A 的内容下、但 `tenant_id` 写成 B 的元数据 / 对象行(FK 检查不受 RLS 约束,
    /// 直接写 SQL 造得出来),A 打开时当作没有,B 也打不开这条内容 —— 和分三次读一样。
    #[sqlx::test(migrations = false)]
    async fn open_content_filters_every_table_by_scope(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        let (a, b) = (tenant(), tenant());
        let id = c
            .create(a, new_content(Uuid::now_v7(), "a"), None)
            .await
            .unwrap()
            .id;
        let tenant_b = b.tenant_id().unwrap();
        let mut tx = p.rt.begin().await.unwrap();
        set_tenant(&mut tx, tenant_b).await;
        for sql in [
            "insert into content_metadata (content_id, tenant_id, file_name) values ($1, $2, 'b')",
            "insert into object (id, content_id, tenant_id, storage_backend_name, object_key, status)
             values (gen_random_uuid(), $1, $2, 'memory', 'b', 'uploaded')",
        ] {
            sqlx::query(sql)
                .bind(id)
                .bind(tenant_b)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();

        // 有 RLS、没有 RLS(只剩 SQL 里的条件)各看一遍
        for _ in 0..2 {
            assert_opened_like_separate_reads(&c, &o, a, id).await;
            let opened = o.open_content(&c, a, id).await.unwrap();
            assert_eq!(opened.metadata().unwrap(), None);
            assert!(opened.objects().unwrap().is_empty());
            for other in [b, ContentScope::Personal] {
                assert_open_is_not_found(&c, &o, other, id).await;
            }
            disable_rls(&p).await;
        }
    }

    /// 关掉本测试库五张表的 RLS(只有表的 owner 能关)。
    async fn disable_rls(p: &Pools) {
        for table in TABLES {
            let sql = format!("alter table {table} disable row level security");
            p.owner.execute(AssertSqlSafe(sql)).await.unwrap();
        }
    }

    /// SQL 里的作用域条件和 RLS 是**两道**防线,各自都要挡得住。关掉 RLS、只剩 SQL 里写的条件,隔离相关的契约照样全过 ——
    /// 否则哪条语句漏写了条件平时看不出来(RLS 替它兜着),换成 BYPASSRLS 的后台账号才露馅。
    #[sqlx::test(migrations = false)]
    async fn scope_conditions_hold_without_rls(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        disable_rls(&p).await;
        let (c, o) = repos(&p);
        get_other_tenant_content_is_not_found_contract(&c, &o).await;
        list_only_current_tenant_contract(&c, &o).await;
        personal_scope_invisible_to_tenant_scope_contract(&c, &o).await;
        tenant_scope_invisible_to_personal_scope_contract(&c, &o).await;
        object_create_requires_parent_in_scope_contract(&c, &o).await;
        open_content_contract(&c, &o).await;
        create_upload_contract(&c, &o).await;
        settle_upload_contract(&c, &o).await;
    }

    #[sqlx::test(migrations = false)]
    async fn nil_tenant_rejected(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        nil_tenant_rejected_contract(&c, &o).await;
        // 纵深:绕过仓储直接写 nil 租户 → 表上的 CHECK 拒(设上 nil 让 RLS 放行,只剩 CHECK 把关)
        let mut tx = p.rt.begin().await.unwrap();
        set_tenant(&mut tx, Uuid::nil()).await;
        let err = sqlx::query("insert into content (id, tenant_id, owner_id) values ($1, $2, $3)")
            .bind(Uuid::now_v7())
            .bind(Uuid::nil())
            .bind(Uuid::now_v7())
            .execute(&mut *tx)
            .await
            .expect_err("nil 租户必须被 CHECK 拒");
        assert_eq!(
            sqlstate(&err).as_deref(),
            Some("23514"),
            "应是 check_violation: {err}"
        );
    }

    /// `ObjectRepo::create` 要求父 content 在**同一作用域**存活:别的租户 / 个人作用域 / 不存在 / 已软删 → `NotFound`
    /// (不能借 FK 不受 RLS 约束,把对象挂到别的租户的 content 下;也不该撞 FK 报 500)。
    /// **只对 PG 跑**:内存 `InMemoryObjectRepo` 拿不到 content 表,不验父行(见 `ObjectRepo::create` 的文档)。
    async fn object_create_requires_parent_in_scope_contract(
        contents: &impl ContentRepo,
        objects: &impl ObjectRepo,
    ) {
        let (a, b) = (tenant(), tenant());
        let owner = Uuid::now_v7();
        let c = contents
            .create(a, new_content(owner, "parent"), None)
            .await
            .unwrap();
        // 别的租户 / 个人作用域:父行不可见 → NotFound,且没写进任何行
        assert!(is_not_found(
            objects
                .create(b, new_object(c.id, &format!("b/{}", c.id)), None)
                .await
        ));
        assert!(is_not_found(
            objects
                .create(
                    ContentScope::Personal,
                    new_object(c.id, &format!("p/{}", c.id)),
                    None
                )
                .await
        ));
        assert!(objects.list_by_content(b, c.id).await.unwrap().is_empty());
        assert!(
            objects
                .list_by_content(ContentScope::Personal, c.id)
                .await
                .unwrap()
                .is_empty()
        );
        // 不存在的父行 → NotFound(不是 FK 违例的 Internal)
        assert!(is_not_found(
            objects
                .create(a, new_object(Uuid::now_v7(), "nowhere"), None)
                .await
        ));
        // 已软删的父行 → NotFound
        let gone = contents
            .create(a, new_content(owner, "gone"), None)
            .await
            .unwrap();
        contents.soft_delete(a, gone.id, now(), None).await.unwrap();
        assert!(is_not_found(
            objects
                .create(a, new_object(gone.id, &format!("a/{}", gone.id)), None)
                .await
        ));
        // 同作用域照常建
        let o = objects
            .create(a, new_object(c.id, &format!("a/{}", c.id)), None)
            .await
            .unwrap();
        assert_eq!(o.content_id, c.id);
    }

    #[sqlx::test(migrations = false)]
    async fn object_create_requires_parent_in_scope(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        object_create_requires_parent_in_scope_contract(&c, &o).await;
    }

    #[sqlx::test(migrations = false)]
    async fn object_key_has_tenant_prefix(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn).await;
        object_key_has_tenant_prefix_contract(
            Arc::new(PgContentRepo::new(p.rt.clone())),
            Arc::new(PgObjectRepo::new(p.rt.clone())),
        )
        .await;
    }

    #[sqlx::test(migrations = false)]
    async fn explicit_object_key_must_have_scope_prefix(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        let p = bootstrap(opts, conn).await;
        explicit_object_key_must_have_scope_prefix_contract(
            Arc::new(PgContentRepo::new(p.rt.clone())),
            Arc::new(PgObjectRepo::new(p.rt.clone())),
        )
        .await;
    }

    /// 五张有 tenant_id 的表。
    const TABLES: [&str; 5] = [
        "content",
        "content_metadata",
        "object",
        "object_metadata",
        "content_derived",
    ];

    async fn count(conn: &mut PgConnection, table: &str) -> i64 {
        sqlx::query_scalar(AssertSqlSafe(format!("select count(*) from {table}")))
            .fetch_one(conn)
            .await
            .unwrap()
    }

    /// `select count(*) from {table} where {cond}`,cond 里一个 `$1` 绑 uuid。
    async fn count_where(conn: &mut PgConnection, table: &str, cond: &str, v: Uuid) -> i64 {
        sqlx::query_scalar(AssertSqlSafe(format!(
            "select count(*) from {table} where {cond}"
        )))
        .bind(v)
        .fetch_one(conn)
        .await
        .unwrap()
    }

    /// [`seed_with_derived`] 铺完后每个租户在各表的行数(content 2 = 原件 + 派生件)。
    const PER_TENANT_ROWS: [(&str, i64); 5] = [
        ("content", 2),
        ("content_metadata", 1),
        ("object", 1),
        ("object_metadata", 1),
        ("content_derived", 1),
    ];

    /// [`seed_with_derived`] 铺下的原件 / 派生件 content id。
    struct DerivedSeed {
        parent: Uuid,
        child: Uuid,
    }

    /// [`seed_one`] + 一条派生件 content + 一行 content_derived(仓储没有派生接口,直接 SQL 在本租户上下文里写)。
    async fn seed_with_derived(
        p: &Pools,
        c: &PgContentRepo,
        o: &PgObjectRepo,
        scope: ContentScope,
        owner: Uuid,
    ) -> DerivedSeed {
        let parent = seed_one(c, o, scope, owner).await.content_id;
        let child = c
            .create(scope, new_content(owner, "derived"), None)
            .await
            .unwrap()
            .id;
        let mut tx = p.rt.begin().await.unwrap();
        set_tenant(&mut tx, scope.tenant_id().unwrap()).await;
        sqlx::query(
            "insert into content_derived (parent_id, content_id, variant, derivation_type, tenant_id)
             values ($1, $2, 'thumb', 'resize', $3)",
        )
        .bind(parent)
        .bind(child)
        .bind(scope.tenant_id())
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        DerivedSeed { parent, child }
    }

    /// 单连接的运行时账号池,连上就留**会话级**残留(`set …`,不是 `set local`:事务结束也不清),
    /// 模拟连接池里一条被别的代码 / 中间件弄脏的连接。
    async fn residual_pool(conn: PgConnectOptions, residual: String) -> PgPool {
        PgPoolOptions::new()
            .max_connections(1)
            .after_connect(move |c, _| {
                let sql = format!("set role {RT_ROLE}; {residual}");
                Box::pin(async move {
                    c.execute(AssertSqlSafe(sql)).await?;
                    Ok(())
                })
            })
            .connect_with(conn)
            .await
            .expect("连带残留的运行时账号池")
    }

    async fn content_ids(conn: &mut PgConnection) -> Vec<Uuid> {
        sqlx::query_scalar("select id from content order by id")
            .fetch_all(conn)
            .await
            .unwrap()
    }

    /// 连接上有会话级残留(`app.personal_scope = 'on'` + `app.tenant_id = B`)时,仓储的 `scoped_tx` 开的事务里
    /// 用**不带作用域条件**的 SQL 查,RLS 仍只放行本作用域的行:租户 A 看不到个人行 / B 的行,个人作用域看不到 B 的行。
    /// (修复前 `scoped_tx` 只设本作用域的变量,另一个残留会让 RLS 的另一支也放行。)
    #[sqlx::test(migrations = false)]
    async fn scoped_tx_ignores_session_residual_of_other_scope(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        use content::__pg_testing;
        let p = bootstrap(opts, conn.clone()).await;
        let (c, o) = repos(&p);
        let (a, b) = (tenant(), tenant());
        let (ta, tb) = (a.tenant_id().unwrap(), b.tenant_id().unwrap());
        let owner = Uuid::now_v7();
        let ca = seed_one(&c, &o, a, owner).await.content_id;
        let cb = seed_one(&c, &o, b, owner).await.content_id;
        let cp = seed_one(&c, &o, ContentScope::Personal, owner)
            .await
            .content_id;

        let dirty = residual_pool(
            conn,
            format!("set app.personal_scope = 'on'; set app.tenant_id = '{tb}'"),
        )
        .await;
        // 前提:残留真的在这条连接上(不经 scoped_tx 直接查 → 看得见 B + 个人)
        {
            let mut x = dirty.acquire().await.unwrap();
            let mut want = vec![cb, cp];
            want.sort();
            assert_eq!(content_ids(&mut x).await, want, "残留应已生效");
        }

        // 租户 A:只见 A(四张有数据的表都只 1 行,且没有非 A 的行)
        let mut tx = __pg_testing::scoped_tx(&dirty, a).await.unwrap();
        assert_eq!(content_ids(&mut tx).await, vec![ca], "租户 A 只应见 A 的行");
        for table in &TABLES[..4] {
            assert_eq!(
                count(&mut tx, table).await,
                1,
                "{table}: 租户 A 只应见 1 行"
            );
            assert_eq!(
                count_where(&mut tx, table, "tenant_id is distinct from $1", ta).await,
                0,
                "{table}: 租户 A 不应见个人 / B 的行"
            );
        }
        tx.rollback().await.unwrap();

        // 个人:只见个人行
        let mut tx = __pg_testing::scoped_tx(&dirty, ContentScope::Personal)
            .await
            .unwrap();
        assert_eq!(
            content_ids(&mut tx).await,
            vec![cp],
            "个人作用域只应见个人行"
        );
        for table in &TABLES[..4] {
            assert_eq!(
                count(&mut tx, table).await,
                1,
                "{table}: 个人作用域只应见 1 行"
            );
            let tenant_rows: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                "select count(*) from {table} where tenant_id is not null"
            )))
            .fetch_one(&mut *tx)
            .await
            .unwrap();
            assert_eq!(tenant_rows, 0, "{table}: 个人作用域不应见任何租户行");
        }
        tx.rollback().await.unwrap();

        // 仓储方法走同一个 scoped_tx:在脏连接上照常只回本作用域
        let ca_repo = PgContentRepo::new(dirty.clone());
        let listed: Vec<Uuid> = ca_repo
            .list(a, owner)
            .await
            .unwrap()
            .iter()
            .map(|x| x.id)
            .collect();
        assert_eq!(listed, vec![ca]);
        assert!(is_not_found(ca_repo.get(a, cp).await));
        assert!(is_not_found(ca_repo.get(ContentScope::Personal, cb).await));
    }

    /// 断言池里那条(唯一的)连接是干净的:三个事务级变量都没残留、不停在事务里、不设作用域就一行也看不到。
    async fn assert_clean(pool: &PgPool, owner: &PgPool, after: &str) {
        let mut connection = pool.acquire().await.unwrap();
        let (pid, tenant, personal, explicit, visible): (i32, String, String, String, i64) =
            sqlx::query_as(
                "select pg_backend_pid(),
                        coalesce(current_setting('app.tenant_id', true), ''),
                        coalesce(current_setting('app.personal_scope', true), ''),
                        coalesce(current_setting('app.explicit_updated_at', true), ''),
                        (select count(*) from content)",
            )
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(
            (tenant.as_str(), personal.as_str(), explicit.as_str()),
            ("", "", ""),
            "{after}: 连接上残留了事务级变量"
        );
        assert_eq!(visible, 0, "{after}: 不设作用域不该看得到行");
        // 从另一条连接看它:刚跑完的那条语句已经结束,且没有开着的事务
        let state: String = sqlx::query_scalar("select state from pg_stat_activity where pid = $1")
            .bind(pid)
            .fetch_one(owner)
            .await
            .unwrap();
        assert_eq!(state, "idle", "{after}: 连接不该停在事务里");
    }

    /// 每个仓储方法跑完(成功、查不到、被库拒绝),连接还回池里都是干净的。
    ///
    /// 读方法不等 COMMIT,读完直接丢弃事务(`pg_support::finish_read`):ROLLBACK 排在这条连接的发送缓冲里,随归还时
    /// 那次 ping 一起发出,收到应答连接才回池 —— 所以下一个借到它的人看到的一定是干净的会话。
    /// 池里只有一条连接,借到的必是刚用过的那条。
    #[sqlx::test(migrations = false)]
    async fn connection_returns_clean_after_every_method(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        let p = bootstrap(opts, conn.clone()).await;
        let pool = residual_pool(conn, String::new()).await;
        let c = PgContentRepo::new(pool.clone());
        let o = PgObjectRepo::new(pool.clone());
        macro_rules! clean_after {
            ($($call:expr),+ $(,)?) => {
                $(
                    let _ = $call.await;
                    assert_clean(&pool, &p.owner, stringify!($call)).await;
                )+
            };
        }
        for scope in [tenant(), ContentScope::Personal] {
            let owner = Uuid::now_v7();
            let Seeded {
                content_id,
                object_id,
                object_key,
            } = seed_one(&c, &o, scope, owner).await;
            let missing = Uuid::now_v7();
            let fields = Content::new(content_id, scope, new_content(owner, "renamed"));
            clean_after!(
                c.get(scope, content_id),
                c.get(scope, missing),
                c.get_many(scope, &[content_id, missing]),
                c.list(scope, owner),
                c.list(scope, missing),
                c.get_metadata(scope, content_id),
                c.get_metadata(scope, missing),
                c.get_metadata_many(scope, &[content_id, missing]),
                o.get(scope, object_id),
                o.get(scope, missing),
                o.list_by_content(scope, content_id),
                o.get_by_location(scope, &location(&object_key)),
                o.get_by_location(scope, &location("nowhere")),
                o.get_metadata(scope, object_id),
                o.get_metadata(scope, missing),
                o.open_content(&c, scope, content_id),
                o.open_content(&c, scope, missing),
                o.open_content_without_metadata(&c, scope, content_id),
                o.open_content_without_metadata(&c, scope, missing),
            );
            clean_after!(
                c.create(scope, new_content(owner, "another"), None),
                c.create(scope, new_content(owner, "rejected\0"), None),
                c.update(scope, &fields, now(), None),
                c.set_status(scope, content_id, ContentStatus::Uploaded, now(), None),
                c.set_metadata(scope, content_metadata(content_id, 1)),
                c.set_metadata(scope, content_metadata(missing, 1)),
                o.create(scope, new_object(content_id, "clean/new"), None),
                o.create(scope, new_object(content_id, &object_key), None),
                o.create(scope, new_object(missing, "clean/orphan"), None),
                o.set_status(scope, object_id, ObjectStatus::Uploaded, now(), None),
                o.set_metadata(scope, object_metadata(object_id, 1)),
                o.set_metadata(scope, object_metadata(missing, 1)),
            );
            // 合并写:成功、撞 key(退回逐步写)、元数据被拒(退回逐步写)、对象不在。池里只有一条连接,
            // 退回时要先放掉手里这条,否则这里会等到超时。
            let uploaded = open_upload(&c, &o, scope, None).await;
            let mut duplicate = new_upload(owner);
            duplicate.object_key = Some(object_key.clone());
            let mut rejected = stored_metadata(&uploaded, 1, T2);
            rejected.etag = Some("e\0".to_owned());
            let gone = ObjectMetadata::new(missing, T2);
            let settle = |metadata| UploadSettlement::new(uploaded.content.id, metadata, T2);
            clean_after!(
                o.create_upload(&c, scope, new_upload(owner), None),
                o.create_upload(&c, scope, duplicate, None),
                o.settle_upload(&c, scope, settle(rejected), None),
                o.settle_upload(&c, scope, settle(stored_metadata(&uploaded, 1, T2)), None),
                o.settle_upload(&c, scope, settle(gone), None),
                o.soft_delete(scope, object_id, now(), None),
                c.soft_delete(scope, content_id, now(), None),
                c.soft_delete(scope, content_id, now(), None),
            );
        }
    }

    /// 只让 `future` 推进 `polls` 次就丢掉它(模拟请求在某个等待点被取消)。
    async fn cancel_after<T>(future: impl Future<Output = T>, polls: usize) {
        let mut future = pin!(future);
        let mut left = polls;
        future::poll_fn(|context| {
            if left == 0 {
                return Poll::Ready(());
            }
            left -= 1;
            future.as_mut().poll(context).map(drop)
        })
        .await;
    }

    /// 读到一半被取消(客户端断开、请求超时)同样不残留:挨个等待点掐断,每次都看连接干不干净。
    #[sqlx::test(migrations = false)]
    async fn cancelled_read_leaves_connection_clean(opts: PgPoolOptions, conn: PgConnectOptions) {
        let p = bootstrap(opts, conn.clone()).await;
        let pool = residual_pool(conn, String::new()).await;
        let c = PgContentRepo::new(pool.clone());
        let o = PgObjectRepo::new(pool.clone());
        for scope in [tenant(), ContentScope::Personal] {
            let owner = Uuid::now_v7();
            let seeded = seed_one(&c, &o, scope, owner).await;
            for polls in 0..8 {
                cancel_after(c.get(scope, seeded.content_id), polls).await;
                assert_clean(&pool, &p.owner, &format!("get 推进 {polls} 次后取消")).await;
                cancel_after(o.open_content(&c, scope, seeded.content_id), polls).await;
                assert_clean(&pool, &p.owner, &format!("合并读推进 {polls} 次后取消")).await;
            }
        }
    }

    /// 等到本测试库里出现一个卡在行锁上的会话(`wait_event_type = 'Lock'`);`finished` 先成立或等了 5 秒 → `false`。
    async fn waits_on_lock(owner: &PgPool, finished: impl Fn() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && !finished() {
            let waiting: i64 = sqlx::query_scalar(
                "select count(*) from pg_stat_activity
                  where datname = current_database() and wait_event_type = 'Lock'",
            )
            .fetch_one(owner)
            .await
            .unwrap();
            if waiting > 0 {
                return true;
            }
            tokio_time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    /// 建对象的父行检查与并发软删的竞态:软删事务已改 deleted_at、未提交时并发 `objects.create`,
    /// 父行检查的 `FOR SHARE` 必须**等**软删提交,然后重查到 deleted_at 非空 → NotFound,库里不留挂在已删内容下的对象。
    /// (修复前检查不加锁,插入时的 FK 检查只拿 FOR KEY SHARE,不和软删的 FOR NO KEY UPDATE 冲突 → 不等、直接建成。)
    #[sqlx::test(migrations = false)]
    async fn object_create_waits_for_concurrent_parent_soft_delete(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        let p = bootstrap(opts, conn).await;
        let (c, _) = repos(&p);
        let a = tenant();
        let ta = a.tenant_id().unwrap();
        let owner = Uuid::now_v7();
        let parent = c
            .create(a, new_content(owner, "parent"), None)
            .await
            .unwrap();

        // 并发软删:改了 deleted_at、不提交(持有该行的 FOR NO KEY UPDATE 锁)
        let mut del = p.rt.begin().await.unwrap();
        set_tenant(&mut del, ta).await;
        let n = sqlx::query("update content set deleted_at = now() where id = $1")
            .bind(parent.id)
            .execute(&mut *del)
            .await
            .unwrap()
            .rows_affected();
        assert_eq!(n, 1);

        let objs = PgObjectRepo::new(p.rt.clone());
        let key = format!("tenants/{ta}/{}/x", parent.id);
        let pid = parent.id;
        let create = tokio::spawn(async move { objs.create(a, new_object(pid, &key), None).await });

        if !waits_on_lock(&p.owner, || create.is_finished()).await {
            del.rollback().await.unwrap();
            panic!(
                "objects.create 应等并发软删提交(父行检查要加 FOR SHARE),实际没等: {:?}",
                create.await.unwrap()
            );
        }
        del.commit().await.unwrap();
        let res = create.await.unwrap();
        assert!(
            matches!(res, Err(ContentError::NotFound)),
            "软删提交后应重查到已删 → NotFound,实际 {res:?}"
        );

        // 库里没有挂在已删内容下的对象
        let mut tx = p.rt.begin().await.unwrap();
        set_tenant(&mut tx, ta).await;
        assert_eq!(
            count_where(&mut tx, "object", "content_id = $1", pid).await,
            0
        );
        tx.rollback().await.unwrap();
    }

    /// 销账与并发软删内容的竞态:软删已改、未提交时来销账 → 等它提交,然后按「内容不在了」处理(`NotFound`,
    /// 对象已翻),和先删后销一样;不会把已删的内容翻成 uploaded,也不死锁。
    #[sqlx::test(migrations = false)]
    async fn settle_upload_waits_for_concurrent_soft_delete(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        let scope = tenant();
        let rows = open_upload(&c, &o, scope, None).await;

        let mut delete = p.rt.begin().await.unwrap();
        set_tenant(&mut delete, scope.tenant_id().unwrap()).await;
        sqlx::query("update content set deleted_at = now() where id = $1")
            .bind(rows.content.id)
            .execute(&mut *delete)
            .await
            .unwrap();
        let settlement = UploadSettlement::new(rows.content.id, stored_metadata(&rows, 5, T2), T2);
        let (contents, objects) = (c.clone(), o.clone());
        let settle = tokio::spawn(async move {
            objects
                .settle_upload(&contents, scope, settlement, None)
                .await
        });
        assert!(
            waits_on_lock(&p.owner, || settle.is_finished()).await,
            "销账应等并发软删提交"
        );
        delete.commit().await.unwrap();

        assert!(is_not_found(settle.await.unwrap()));
        assert!(is_not_found(c.get(scope, rows.content.id).await));
        let object = o.get(scope, rows.object.id).await.unwrap();
        assert_eq!(object.status, ObjectStatus::Uploaded);
    }

    /// 直接 SQL:运行时账号不设 app.tenant_id / app.personal_scope → 每张表 0 行、写不进;
    /// 设了才看得到本作用域的行。顺带审计:运行时账号非 owner、无 BYPASSRLS,五张表都 ENABLE + FORCE RLS 且有策略。
    #[sqlx::test(migrations = false)]
    async fn query_without_tenant_setting_returns_nothing(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        let p = bootstrap(opts, conn).await;
        let (c, o) = repos(&p);
        let t = tenant();
        let tid = t.tenant_id().unwrap();
        let b = tenant();
        let tid_b = b.tenant_id().unwrap();
        let owner = Uuid::now_v7();
        // 两个租户各铺一整套(content_derived 也铺),外加一套个人内容
        let seeded_a = seed_with_derived(&p, &c, &o, t, owner).await;
        seed_with_derived(&p, &c, &o, b, owner).await;
        seed_one(&c, &o, ContentScope::Personal, owner).await;

        use sqlx::Acquire;
        let mut rt = p.rt.acquire().await.unwrap();
        // 账号审计
        let (who, bypass): (String, bool) = sqlx::query_as(
            "select current_user::text, rolbypassrls from pg_roles where rolname = current_user",
        )
        .fetch_one(&mut *rt)
        .await
        .unwrap();
        assert_eq!(who, RT_ROLE);
        assert!(!bypass, "运行时账号不得 BYPASSRLS");
        for table in TABLES {
            let (owner_name, rls, force, policies): (String, bool, bool, i64) = sqlx::query_as(
                "select pg_get_userbyid(c.relowner)::text, c.relrowsecurity, c.relforcerowsecurity,
                        (select count(*) from pg_policies p
                          where p.schemaname = 'content' and p.tablename = c.relname)
                   from pg_class c join pg_namespace n on n.oid = c.relnamespace
                  where n.nspname = 'content' and c.relname = $1",
            )
            .bind(table)
            .fetch_one(&mut *rt)
            .await
            .unwrap();
            assert_ne!(owner_name, RT_ROLE, "{table}: 运行时账号不得是 owner");
            assert!(rls && force, "{table}: 必须 ENABLE + FORCE RLS");
            assert!(policies >= 1, "{table}: 必须有策略");
        }

        // 不设任何作用域:读 0 行
        for table in TABLES {
            assert_eq!(count(&mut rt, table).await, 0, "{table} 不设租户应 0 行");
        }
        // 不设任何作用域:写不进(WITH CHECK)
        let err = sqlx::query("insert into content (id, tenant_id, owner_id) values ($1, $2, $3)")
            .bind(Uuid::now_v7())
            .bind(tid)
            .bind(owner)
            .execute(&mut *rt)
            .await
            .expect_err("不设租户不许写");
        assert_eq!(
            sqlstate(&err).as_deref(),
            Some("42501"),
            "应是 RLS 拒绝: {err}"
        );

        // 设了租户 A:用**不带 tenant_id 条件**的 SQL 查,每张表都只见 A 自己那套
        // (content 2 行 = 原件 + 派生件,其余各 1 行);B 的行、个人行一行都看不见 —— 只靠 RLS 隔开。
        let mut tx = Acquire::begin(&mut *rt).await.unwrap();
        set_tenant(&mut tx, tid).await;
        for (table, n) in PER_TENANT_ROWS {
            assert_eq!(
                count(&mut tx, table).await,
                n,
                "{table} 设租户 A 后应只见 A 的 {n} 行"
            );
            assert_eq!(
                count_where(&mut tx, table, "tenant_id is distinct from $1", tid).await,
                0,
                "{table}: A 的上下文里不该出现任何非 A 的行(B / 个人)"
            );
        }
        tx.commit().await.unwrap();
        // B 的数据确实在库里(换到 B 的上下文,同样的 SQL 看得见),上面的 0 不是因为没铺数据
        let mut tx = Acquire::begin(&mut *rt).await.unwrap();
        set_tenant(&mut tx, tid_b).await;
        for (table, n) in PER_TENANT_ROWS {
            assert_eq!(
                count_where(&mut tx, table, "tenant_id = $1", tid_b).await,
                n,
                "{table}: B 的上下文应看到 B 的 {n} 行"
            );
        }
        tx.commit().await.unwrap();
        // 在 A 的上下文里写 tenant_id = B → WITH CHECK 拒(42501):插 content / content_derived、把 A 的行改成 B
        let (ca, ca_child) = (seeded_a.parent, seeded_a.child);
        for (sql, binds) in [
            (
                "insert into content (id, tenant_id, owner_id) values ($1, $2, $3)",
                vec![Uuid::now_v7(), tid_b, owner],
            ),
            (
                "insert into content_derived (parent_id, content_id, variant, derivation_type, tenant_id)
                 values ($1, $2, 'x', 'y', $3)",
                vec![ca, ca_child, tid_b],
            ),
            (
                "update content set tenant_id = $2 where id = $1",
                vec![ca, tid_b],
            ),
        ] {
            let mut tx = Acquire::begin(&mut *rt).await.unwrap();
            set_tenant(&mut tx, tid).await;
            let mut q = sqlx::query(sql);
            for b in binds {
                q = q.bind(b);
            }
            let err = q
                .execute(&mut *tx)
                .await
                .expect_err("A 的上下文里写 B 的 tenant_id 必须被拒");
            assert_eq!(
                sqlstate(&err).as_deref(),
                Some("42501"),
                "应是 RLS WITH CHECK 拒绝: {sql}: {err}"
            );
            tx.rollback().await.unwrap();
        }
        // 事务级 set_config:提交后不残留(同一连接再查 → 0 行)
        assert_eq!(
            count(&mut rt, "content").await,
            0,
            "事务结束后租户上下文不残留"
        );

        let mut tx = Acquire::begin(&mut *rt).await.unwrap();
        sqlx::query("select set_config('app.personal_scope', 'on', true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        assert_eq!(
            count(&mut tx, "content").await,
            1,
            "个人作用域只见个人那 1 行"
        );
        tx.commit().await.unwrap();
        assert_eq!(
            count(&mut rt, "content").await,
            0,
            "事务结束后个人作用域不残留"
        );
    }

    /// 迁移 0005 只删那四个有等价替代的索引;回滚后全部索引的定义和删之前一字不差。
    #[sqlx::test(migrations = false)]
    async fn redundant_indexes_are_dropped_and_restored(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        /// content schema 里全部索引的 (名字, 定义)。
        async fn indexes(owner: &PgPool) -> BTreeMap<String, String> {
            let rows: Vec<(String, String)> = sqlx::query_as(
                "select indexname::text, indexdef from pg_indexes where schemaname = 'content'",
            )
            .fetch_all(owner)
            .await
            .unwrap();
            rows.into_iter().collect()
        }
        let owner = owner_pool(opts, conn).await;
        CONTENT_MIGRATOR.run_to(4, &owner).await.expect("跑到 0004");
        let before = indexes(&owner).await;
        CONTENT_MIGRATOR.run(&owner).await.expect("跑 0005");
        let mut expected = before.clone();
        for dropped in [
            "content_alive_id_idx",
            "object_content_alive_idx",
            "content_metadata_tenant_idx",
            "object_metadata_tenant_idx",
        ] {
            assert!(expected.remove(dropped).is_some(), "{dropped} 本来应在");
        }
        assert_eq!(indexes(&owner).await, expected);
        CONTENT_MIGRATOR.undo(&owner, 4).await.expect("回滚 0005");
        assert_eq!(indexes(&owner).await, before);
    }

    /// 迁移:旧库里所有 tenant_id(nil 或旧 API 收下的任意客户端值)全部归入默认租户(子表从 content 回填);
    /// 迁移后用默认租户作用域能读回旧数据,旧 key 不搬家。
    #[sqlx::test(migrations = false)]
    async fn legacy_nil_rows_migrated_to_default_tenant(
        opts: PgPoolOptions,
        conn: PgConnectOptions,
    ) {
        let owner = owner_pool(opts, conn.clone()).await;
        // 只跑到多租户之前的版本(0001 + 0002),铺旧形状的数据
        CONTENT_MIGRATOR.run_to(2, &owner).await.expect("跑到 0002");
        let (legacy, child, other) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
        let (legacy_obj, other_obj) = (Uuid::now_v7(), Uuid::now_v7());
        let other_tenant = Uuid::now_v7();
        let user = Uuid::now_v7();
        for (id, tenant) in [
            (legacy, Uuid::nil()),
            (child, Uuid::nil()),
            (other, other_tenant),
        ] {
            sqlx::query(
                "insert into content (id, tenant_id, owner_id, name, status)
                 values ($1, $2, $3, 'old', 'uploaded')",
            )
            .bind(id)
            .bind(tenant)
            .bind(user)
            .execute(&owner)
            .await
            .unwrap();
        }
        sqlx::query("insert into content_metadata (content_id, file_size) values ($1, 42)")
            .bind(legacy)
            .execute(&owner)
            .await
            .unwrap();
        for (oid, cid) in [(legacy_obj, legacy), (other_obj, other)] {
            sqlx::query(
                "insert into object (id, content_id, storage_backend_name, object_key, status)
                 values ($1, $2, 'memory', $3, 'uploaded')",
            )
            .bind(oid)
            .bind(cid)
            .bind(format!("{cid}/old"))
            .execute(&owner)
            .await
            .unwrap();
        }
        sqlx::query("insert into object_metadata (object_id, size_bytes) values ($1, 42)")
            .bind(legacy_obj)
            .execute(&owner)
            .await
            .unwrap();
        sqlx::query(
            "insert into content_derived (parent_id, content_id, variant, derivation_type)
             values ($1, $2, 'thumb', 'resize')",
        )
        .bind(legacy)
        .bind(child)
        .execute(&owner)
        .await
        .unwrap();

        // 跑剩下的迁移(多租户)
        CONTENT_MIGRATOR.run(&owner).await.expect("跑多租户迁移");
        let rt = runtime_pool(&owner, conn).await;
        let p = Pools { owner, rt };
        let (c, o) = repos(&p);

        // 旧 nil 行 → 默认租户可读(content / metadata / object / object_metadata)
        let d = ContentScope::try_new_tenant(DEFAULT_TENANT_ID).unwrap();
        let got = c.get(d, legacy).await.expect("旧内容归入默认租户");
        assert_eq!(got.tenant_id, Some(DEFAULT_TENANT_ID));
        assert_eq!(c.get_metadata(d, legacy).await.unwrap().file_size, Some(42));
        let objs = o.list_by_content(d, legacy).await.unwrap();
        let object_ids: Vec<Uuid> = objs.iter().map(|x| x.id).collect();
        assert_eq!(object_ids, vec![legacy_obj]);
        assert_eq!(
            o.get_metadata(d, legacy_obj).await.unwrap().size_bytes,
            Some(42)
        );
        assert_eq!(
            c.list(d, user).await.unwrap().len(),
            3,
            "legacy + child + 旧的任意租户行"
        );
        // 旧 key 不搬家,照旧能按原 key 查到
        assert_eq!(
            o.get_by_location(d, &location(&format!("{legacy}/old")))
                .await
                .unwrap()
                .id,
            legacy_obj
        );
        // 旧 API 收客户端传的任意 tenant_id:非 nil 的旧行也一律归入默认租户,原值作用域下看不到
        assert_eq!(
            c.get(d, other).await.unwrap().tenant_id,
            Some(DEFAULT_TENANT_ID)
        );
        assert_eq!(o.get(d, other_obj).await.unwrap().content_id, other);
        let x = ContentScope::try_new_tenant(other_tenant).unwrap();
        assert!(is_not_found(c.get(x, other).await));
        assert!(is_not_found(o.get(x, other_obj).await));

        // 直接 SQL:content_derived 也回填到默认租户;任何表都不再有 nil 行
        let mut tx = p.rt.begin().await.unwrap();
        set_tenant(&mut tx, DEFAULT_TENANT_ID).await;
        let derived: Vec<Option<Uuid>> =
            sqlx::query_scalar("select tenant_id from content_derived")
                .fetch_all(&mut *tx)
                .await
                .unwrap();
        assert_eq!(derived, vec![Some(DEFAULT_TENANT_ID)]);
        tx.rollback().await.unwrap();
        let mut tx = p.rt.begin().await.unwrap();
        set_tenant(&mut tx, Uuid::nil()).await;
        for table in TABLES {
            assert_eq!(
                count(&mut tx, table).await,
                0,
                "{table} 不应再有 nil 租户行"
            );
        }
        tx.rollback().await.unwrap();
    }
}
