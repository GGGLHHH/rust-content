//! service 方法的**纯数据结果**:一次性上传 [`UploadOutcome`]、预览 [`Preview`]、两步上传第一步 [`PrepareOutcome`]。
//! 和 `input` 模块对称(入参 ↔ 结果);app 把它们映射成自己的对外响应 DTO。

use bytes::Bytes;

use crate::types::{Content, ContentMetadata, Object};

/// 一次性上传的结果(**纯数据**):内容 + 其主对象。app 映射成自己的对外响应 DTO。
/// (类比 idm 的 `AuthOutcome`。)
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct UploadOutcome {
    /// 已是 `Uploaded` 的内容。
    pub content: Content,
    /// 已是 `Uploaded` 的主对象。
    pub object: Object,
}

/// 展示用表示:字节 + **怎么展示它的说明书**。
/// 前端/HTTP 边界按 `metadata.mime_type` 决定渲染(`<img>` / `<video>` / pdf)与 Content-Type;
/// `download_content` 保持裸 Bytes(存盘语义,要元数据自己查)—— 两者的又一领域区别。
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Preview {
    /// 主对象的字节。
    pub data: Bytes,
    /// 未同步过元数据 → `None`,调用方兜底(application/octet-stream)。
    pub metadata: Option<ContentMetadata>,
}

/// 两步上传第一步的结果:账已建、格已占、凭证已签。
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct PrepareOutcome {
    /// 新建的内容(`Created`)。
    pub content: Content,
    /// 占好位置的对象(`Created`),客户端往它的 `object_key` 直传。
    pub object: Object,
    /// 直传凭证;`None` = 后端不支持 → 调用方回退一步上传。
    pub upload_url: Option<String>,
}
