//! 对象 key 的作用域规则:服务生成的 key 长什么样([`mint`]),调用方显式给的 key 要满足什么([`check`])。
//! 两者共用同一个前缀([`scope_prefix`]),所以生成的 key 一定通过校验。只给 `content_service` 用。

use uuid::Uuid;

use crate::content_error::ContentError;
use crate::content_scope::ContentScope;
use crate::types::Content;

/// 服务生成的对象 key(调用方没给 `object_key` 时):
/// 租户内容 `tenants/{tenant_id}/{content_id}/{uuid}`,个人内容 `personal/{owner_id}/{content_id}/{uuid}`。
/// 前缀让存储后端按租户 / 个人分目录(便于按前缀清理、配额、审计);已有对象的 key 存在库里,不搬家。
pub(crate) fn mint(scope: ContentScope, content: &Content) -> String {
    let leaf = Uuid::now_v7();
    let prefix = scope_prefix(scope, content.owner_id);
    format!("{prefix}{}/{leaf}", content.id)
}

/// 本作用域的对象 key 前缀(带结尾 `/`):租户 `tenants/{tenant_id}/`,个人 `personal/{owner_id}/`。
/// 生成和校验调用方显式给的 key 共用这一处。
fn scope_prefix(scope: ContentScope, owner_id: Uuid) -> String {
    match scope {
        ContentScope::Tenant(tenant_id) => format!("tenants/{tenant_id}/"),
        ContentScope::Personal => format!("personal/{owner_id}/"),
    }
}

/// 调用方显式给的 `object_key`:必须落在本作用域前缀下([`scope_prefix`]),前缀后不能为空,
/// 也不能有 `..` 段(按 `/` 和 `\\` 切;防文件系统类后端把 `tenants/{A}/../{B}/x` 解析出前缀)。
/// 否则 → `InvalidInput`。不校验的话,租户 A 传 `tenants/{B}/…` 就能把字节写进 / 覆盖 B 的目录。
pub(crate) fn check(scope: ContentScope, owner_id: Uuid, key: &str) -> Result<(), ContentError> {
    let prefix = scope_prefix(scope, owner_id);
    let rest = key.strip_prefix(prefix.as_str()).ok_or_else(|| {
        ContentError::InvalidInput(format!("object_key must start with \"{prefix}\""))
    })?;
    if rest.is_empty() || rest.split(['/', '\\']).any(|segment| segment == "..") {
        return Err(ContentError::InvalidInput(format!(
            "object_key must be a non-empty path under \"{prefix}\" without \"..\" segments"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use time::OffsetDateTime;
    use uuid::Uuid;

    use crate::content_scope::ContentScope;
    use crate::object_key;
    use crate::repo::NewContent;
    use crate::types::Content;

    /// 生成的 key 用内容自己的 owner / id:租户 `tenants/{t}/{content_id}/{uuid}`、个人 `personal/{owner}/…`。
    #[test]
    fn minted_object_key_uses_scope_prefix_and_content_ids() {
        let owner = Uuid::now_v7();
        let tenant = Uuid::now_v7();
        let content = Content::new(
            Uuid::now_v7(),
            ContentScope::Tenant(tenant),
            NewContent::new(owner, OffsetDateTime::UNIX_EPOCH),
        );
        let tenant_key = object_key::mint(ContentScope::Tenant(tenant), &content);
        let tenant_head = format!("tenants/{tenant}/{}/", content.id);
        assert!(tenant_key.starts_with(&tenant_head), "{tenant_key}");
        let personal_key = object_key::mint(ContentScope::Personal, &content);
        let personal_head = format!("personal/{owner}/{}/", content.id);
        assert!(personal_key.starts_with(&personal_head), "{personal_key}");
    }
}
