//! 打开一条内容时一次取齐的东西:[`OpenedContent`]。

use anyhow::anyhow;

use crate::content_error::ContentError;
use crate::object_status::ObjectStatus;
use crate::types::{Content, ContentMetadata, Object};

/// 一次取齐的一条内容:内容行、全部存活对象,多数时候还有元数据(**纯数据**,取那一刻的快照)。
///
/// 取的时候只判「看不看得见」,**不判状态、不挑对象**:调用方通常先看 [`content`](Self::content) 判归属,过了再用
/// [`primary_object`](Self::primary_object) 或 [`ContentService`](crate::ContentService) 的 `*_opened` 方法读字节,
/// 「还没传完」「没有可下载的对象」到那时才报。库里哪一行认不出来(对象的状态、整行元数据)也是**用到它时才报**,
/// 用不到就不碍事。判断的先后和逐个查一样,只是不再反复查库。
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct OpenedContent {
    /// 内容行。
    pub content: Content,
    /// 存活对象(按 id asc = 建序)。有一行的状态认不出来时改存那个状态串。
    objects: Result<Vec<Object>, String>,
    /// 元数据,没写过 → `None`。没读出来(那一行解不开,或者打开时就没读)时改存原因。
    metadata: Result<Option<ContentMetadata>, String>,
}

impl OpenedContent {
    /// 用内容行和读对象的结果组装,**不带元数据**(要带就接着 [`Self::with_metadata`])。
    /// 自己覆盖 [`ObjectRepo`](crate::ObjectRepo) 的合并读时用它。
    ///
    /// # Errors
    ///
    /// `objects` 是错误就原样上抛;只有 `InvalidStatus` 先收着,等到取对象时再报。
    pub fn try_new(
        content: Content,
        objects: Result<Vec<Object>, ContentError>,
    ) -> Result<Self, ContentError> {
        let objects = match objects {
            Ok(objects) => Ok(objects),
            Err(ContentError::InvalidStatus(status)) => Err(status),
            Err(error) => return Err(error),
        };
        Ok(Self {
            content,
            objects,
            metadata: Err("content was opened without its metadata".to_owned()),
        })
    }

    /// 带上读元数据的结果(就是 [`ContentRepo::get_metadata`](crate::ContentRepo::get_metadata) 返回的那个):
    /// `NotFound` = 没写过;别的错误先收着(只留消息),等到取元数据时再报。
    #[must_use]
    pub fn with_metadata(self, metadata: Result<ContentMetadata, ContentError>) -> Self {
        let metadata = match metadata {
            Ok(metadata) => Ok(Some(metadata)),
            Err(ContentError::NotFound) => Ok(None),
            Err(error) => Err(format!("{error:#}")),
        };
        Self { metadata, ..self }
    }

    /// 元数据;没写过 → `None`。
    ///
    /// # Errors
    ///
    /// 没读出来 → `Internal`:那一行解不开(手工改库才会有),或者内容是用
    /// [`ContentService::open_content_without_metadata`](crate::ContentService::open_content_without_metadata) 打开的。
    pub fn metadata(&self) -> Result<Option<&ContentMetadata>, ContentError> {
        match &self.metadata {
            Ok(metadata) => Ok(metadata.as_ref()),
            Err(reason) => Err(ContentError::Internal(anyhow!(reason.clone()))),
        }
    }

    /// 同 [`Self::metadata`],取走所有权。
    ///
    /// # Errors
    ///
    /// 同 [`Self::metadata`]。
    pub fn into_metadata(self) -> Result<Option<ContentMetadata>, ContentError> {
        self.metadata
            .map_err(|reason| ContentError::Internal(anyhow!(reason)))
    }

    /// 全部存活对象(按建序)。
    ///
    /// # Errors
    ///
    /// 有一行的状态认不出来 → `InvalidStatus`。
    pub fn objects(&self) -> Result<&[Object], ContentError> {
        match &self.objects {
            Ok(objects) => Ok(objects),
            Err(status) => Err(ContentError::InvalidStatus(status.clone())),
        }
    }

    /// 同 [`Self::objects`],取走所有权。
    ///
    /// # Errors
    ///
    /// 同 [`Self::objects`]。
    pub fn into_objects(self) -> Result<Vec<Object>, ContentError> {
        self.objects.map_err(ContentError::InvalidStatus)
    }

    /// 状态闸 + 主对象选择(下载 / 预览 / 签名地址共用,一处收口):
    /// 内容状态 ∈ {Uploaded, Processed, Archived} → 第一个(最早建的)Uploaded 对象。
    ///
    /// # Errors
    ///
    /// 状态不允许 → `NotReady`;没有已上传的对象 → `NotFound`;对象状态认不出来 → `InvalidStatus`。
    pub fn primary_object(&self) -> Result<&Object, ContentError> {
        self.content.status.check_downloadable()?;
        self.objects()?
            .iter()
            .find(|object| object.status == ObjectStatus::Uploaded)
            .ok_or(ContentError::NotFound)
    }
}

#[cfg(test)]
mod tests {
    use time::OffsetDateTime;
    use uuid::Uuid;

    use super::*;
    use crate::content_scope::ContentScope;
    use crate::content_status::ContentStatus;
    use crate::repo::NewContent;

    fn content(status: ContentStatus) -> Content {
        let new = NewContent::new(Uuid::now_v7(), OffsetDateTime::UNIX_EPOCH);
        let mut content = Content::new(Uuid::now_v7(), ContentScope::Personal, new);
        content.status = status;
        content
    }

    /// 对象状态认不出来:取的时候不报;内容状态不允许时先报 `NotReady`,轮到取对象才报 `InvalidStatus`。
    #[test]
    fn unknown_object_status_surfaces_only_when_objects_are_used() {
        let unknown = || Err(ContentError::InvalidStatus("quarantined".to_owned()));
        let opened = OpenedContent::try_new(content(ContentStatus::Created), unknown()).unwrap();
        assert!(matches!(
            opened.primary_object(),
            Err(ContentError::NotReady(_))
        ));
        let opened = OpenedContent::try_new(content(ContentStatus::Uploaded), unknown()).unwrap();
        for error in [
            opened.primary_object().map(drop).unwrap_err(),
            opened.objects().map(drop).unwrap_err(),
            opened.into_objects().map(drop).unwrap_err(),
        ] {
            assert!(
                matches!(&error, ContentError::InvalidStatus(status) if status == "quarantined"),
                "应带着原来的状态串,实际 {error:?}"
            );
        }
    }

    /// 读对象出的别的错误(库故障等)不收着,直接上抛。
    #[test]
    fn other_object_errors_fail_the_open() {
        let failed = Err(ContentError::Conflict("x".to_owned()));
        let opened = OpenedContent::try_new(content(ContentStatus::Uploaded), failed);
        assert!(matches!(opened, Err(ContentError::Conflict(_))));
    }

    /// 元数据没读出来(解不开 / 打开时没读):内容、对象照常用,取元数据才报 `Internal`,带着原因;
    /// 没写过是 `None`,不和「没读」混在一起。
    #[test]
    fn missing_metadata_surfaces_only_when_it_is_used() {
        let opened = OpenedContent::try_new(content(ContentStatus::Created), Ok(Vec::new()));
        let not_read = opened.unwrap();
        let broken = ContentError::Internal(anyhow!("tags 解不开").context("读元数据"));
        let undecodable = not_read.clone().with_metadata(Err(broken));
        for (opened, reason) in [(not_read, "without"), (undecodable, "tags 解不开")] {
            assert!(opened.objects().unwrap().is_empty());
            for error in [
                opened.metadata().map(drop).unwrap_err(),
                opened.clone().into_metadata().map(drop).unwrap_err(),
            ] {
                let ContentError::Internal(error) = error else {
                    panic!("应是 Internal,实际 {error:?}");
                };
                assert!(error.to_string().contains(reason), "{error}");
            }
            let never_written = opened.with_metadata(Err(ContentError::NotFound));
            assert_eq!(never_written.metadata().unwrap(), None);
            assert_eq!(never_written.into_metadata().unwrap(), None);
        }
    }
}
