//! API keys.

use std::time::Duration;

use conveyor_core::{ApiKey, CoreError, KeyHash, KeyStore, Login, NewApiKey, Result, Session};
use sqlx::PgPool;
use sqlx::types::time::OffsetDateTime;
use uuid::Uuid;

use crate::store::{PgJobStore, db, secs};

#[derive(sqlx::FromRow)]
struct KeyRow {
    id: Uuid,
    name: String,
    role: String,
    queues: Vec<String>,
    rate_per_sec: Option<i32>,
    created_at: OffsetDateTime,
    last_used_at: Option<OffsetDateTime>,
    revoked_at: Option<OffsetDateTime>,
}

impl TryFrom<KeyRow> for ApiKey {
    type Error = CoreError;

    fn try_from(row: KeyRow) -> Result<Self> {
        Ok(ApiKey {
            id: row.id,
            name: row.name,
            role: row.role.parse()?,
            queues: row.queues,
            rate_per_sec: row.rate_per_sec,
            created_at: row.created_at,
            last_used_at: row.last_used_at,
            revoked_at: row.revoked_at,
        })
    }
}

impl KeyStore for PgJobStore {
    async fn create_key(&self, key: NewApiKey, hash: &KeyHash) -> Result<ApiKey> {
        key.validate()?;
        sqlx::query_as::<_, KeyRow>(
            r"
            --sql create api key
            insert into api_keys (id, name, role, queues, rate_per_sec, key_hash)
            values ($1, $2, $3, $4, $5, $6)
            returning id, name, role, queues, rate_per_sec, created_at, last_used_at, revoked_at
            ",
        )
        .bind(Uuid::now_v7())
        .bind(&key.name)
        .bind(key.role.as_str())
        .bind(&key.queues)
        .bind(key.rate_per_sec)
        .bind(hash.as_str())
        .fetch_one(self.pool())
        .await
        .map_err(db)?
        .try_into()
    }

    async fn list_keys(&self) -> Result<Vec<ApiKey>> {
        let rows: Vec<KeyRow> = sqlx::query_as(
            r"
            --sql list api keys
            select id, name, role, queues, rate_per_sec, created_at, last_used_at, revoked_at
            from api_keys
            order by created_at desc, id desc
            ",
        )
        .fetch_all(self.pool())
        .await
        .map_err(db)?;
        rows.into_iter().map(TryInto::try_into).collect()
    }

    async fn revoke_key(&self, id: Uuid) -> Result<ApiKey> {
        sqlx::query_as::<_, KeyRow>(
            r"
            --sql revoke api key
            update api_keys set revoked_at = coalesce(revoked_at, now())
            where id = $1
            returning id, name, role, queues, rate_per_sec, created_at, last_used_at, revoked_at
            ",
        )
        .bind(id)
        .fetch_optional(self.pool())
        .await
        .map_err(db)?
        .ok_or(CoreError::NotFound)?
        .try_into()
    }

    async fn authenticate(&self, hash: &KeyHash) -> Result<Option<ApiKey>> {
        let row: Option<KeyRow> = sqlx::query_as(
            r"
            --sql authenticate api key
            select id, name, role, queues, rate_per_sec, created_at, last_used_at, revoked_at
            from api_keys
            where key_hash = $1 and revoked_at is null
            ",
        )
        .bind(hash.as_str())
        .fetch_optional(self.pool())
        .await
        .map_err(db)?;
        let Some(row) = row else {
            return Ok(None);
        };
        touch(self.pool(), row.id).await?;
        row.try_into().map(Some)
    }

    async fn key_is_active(&self, id: Uuid) -> Result<bool> {
        sqlx::query_scalar(
            "select exists (select 1 from api_keys where id = $1 and revoked_at is null)",
        )
        .bind(id)
        .fetch_one(self.pool())
        .await
        .map_err(db)
    }

    async fn create_session(&self, token: &KeyHash, login: &Login, ttl: Duration) -> Result<()> {
        let (key_id, root_hash) = match login {
            Login::Key(id) => (Some(*id), None),
            Login::Root(hash) => (None, Some(hash.as_str())),
        };
        // logins are rare, so each one also removes those that expired
        sqlx::query(
            r"
            --sql create dashboard session
            with expired as (delete from dashboard_sessions where expires_at < now())
            insert into dashboard_sessions (token_hash, key_id, root_hash, expires_at)
            values ($1, $2, $3, now() + make_interval(secs => $4))
            ",
        )
        .bind(token.as_str())
        .bind(key_id)
        .bind(root_hash)
        .bind(secs(ttl))
        .execute(self.pool())
        .await
        .map_err(db)?;
        Ok(())
    }

    async fn session(&self, token: &KeyHash) -> Result<Option<Session>> {
        let login: Option<(Option<Uuid>, Option<String>)> = sqlx::query_as(
            r"
            --sql dashboard session
            select key_id, root_hash from dashboard_sessions
            where token_hash = $1 and expires_at > now()
            ",
        )
        .bind(token.as_str())
        .fetch_optional(self.pool())
        .await
        .map_err(db)?;
        match login {
            None => Ok(None),
            Some((_, Some(hash))) => Ok(Some(Session::Root(KeyHash::from_stored(hash)))),
            Some((key_id, None)) => {
                let key: Option<KeyRow> = sqlx::query_as(
                    r"
                    --sql key of a dashboard session
                    select id, name, role, queues, rate_per_sec, created_at, last_used_at, revoked_at
                    from api_keys where id = $1 and revoked_at is null
                    ",
                )
                .bind(key_id)
                .fetch_optional(self.pool())
                .await
                .map_err(db)?;
                key.map(|key| key.try_into().map(Session::Key)).transpose()
            }
        }
    }

    async fn delete_session(&self, token: &KeyHash) -> Result<()> {
        sqlx::query("delete from dashboard_sessions where token_hash = $1")
            .bind(token.as_str())
            .execute(self.pool())
            .await
            .map_err(db)?;
        Ok(())
    }

    async fn has_admin_key(&self) -> Result<bool> {
        sqlx::query_scalar(
            "select exists (select 1 from api_keys where role = 'admin' and revoked_at is null)",
        )
        .fetch_one(self.pool())
        .await
        .map_err(db)
    }
}

/// Records a use at most once a minute, so a busy key does not turn every request into
/// a write.
async fn touch(pool: &PgPool, id: Uuid) -> Result<()> {
    sqlx::query(
        r"
        --sql touch api key
        update api_keys set last_used_at = now()
        where id = $1 and (last_used_at is null or last_used_at < now() - interval '1 minute')
        ",
    )
    .bind(id)
    .execute(pool)
    .await
    .map_err(db)?;
    Ok(())
}
